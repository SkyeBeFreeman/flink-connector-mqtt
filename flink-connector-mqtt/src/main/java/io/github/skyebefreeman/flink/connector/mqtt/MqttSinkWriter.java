/*
 * Copyright 2026 The flink-connector-mqtt Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.github.skyebefreeman.flink.connector.mqtt;

import io.github.skyebefreeman.flink.connector.mqtt.internal.ExponentialBackoff;
import io.github.skyebefreeman.flink.connector.mqtt.internal.MqttClientFacade;
import io.github.skyebefreeman.flink.connector.mqtt.internal.MqttFailureClassifier;
import io.github.skyebefreeman.flink.connector.mqtt.internal.MqttSinkMetrics;
import io.github.skyebefreeman.flink.connector.mqtt.internal.PublishRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.SinkWriter.Context;
import org.apache.flink.api.java.functions.KeySelector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Publishes records to MQTT with at-least-once semantics.
 *
 * <p>The writer keeps a bounded set of pending records. {@code maxInFlight} limits the number of
 * PUBLISH calls awaiting an acknowledgement at any moment; {@code maxPending} bounds the total
 * number of accepted but not yet completed records, including those waiting for a retry.
 *
 * @param <T> type of the records written to the sink
 * @author Haotian Zhang
 */
@PublicEvolving
public class MqttSinkWriter<T> implements SinkWriter<T> {

  private static final Logger LOG = LoggerFactory.getLogger(MqttSinkWriter.class);

  /**
   * Hard cap on attempts per record. The retry budget normally binds first; this only protects
   * against a misconfigured budget combined with a very small backoff.
   */
  private static final int MAX_ATTEMPTS = 100;

  private static final int MAX_TOPIC_BYTES = 65_535;

  private final MqttSinkOptions options;
  private final TopicSelector<T> topicSelector;
  private final SerializationSchema<T> serializationSchema;
  private final KeySelector<T, ?> keySelector;
  private final UserPropertiesSelector<T> userPropertiesSelector;
  private final MqttClientFacade client;
  private final ScheduledExecutorService retryScheduler;
  private final MqttSinkMetrics metrics;
  private final ExponentialBackoff backoff;

  private final ReentrantLock lock = new ReentrantLock();
  private final Condition notFull = lock.newCondition();
  private final Condition drained = lock.newCondition();

  /** Records without a key, waiting for a free in-flight slot. */
  private final Deque<Pending> waiting = new ArrayDeque<>();

  /** Per-key lanes; a key is published strictly serially when key ordering is enabled. */
  private final Map<Object, Deque<Pending>> lanes = new HashMap<>();

  /** Keys whose lane has records and that are not currently in flight. */
  private final LinkedHashSet<Object> readyKeys = new LinkedHashSet<>();

  /** Keys with a PUBLISH in flight. */
  private final Set<Object> busyKeys = new HashSet<>();

  private volatile int inFlight;
  private volatile int pendingCount;
  private volatile Throwable fatalError;
  private volatile boolean closed;

  MqttSinkWriter(
      MqttSinkOptions options,
      TopicSelector<T> topicSelector,
      SerializationSchema<T> serializationSchema,
      KeySelector<T, ?> keySelector,
      UserPropertiesSelector<T> userPropertiesSelector,
      MqttClientFacade client,
      ScheduledExecutorService retryScheduler,
      MqttSinkMetrics metrics) {
    this.options = options;
    this.topicSelector = topicSelector;
    this.serializationSchema = serializationSchema;
    this.keySelector = keySelector;
    this.userPropertiesSelector = userPropertiesSelector;
    this.client = client;
    this.retryScheduler = retryScheduler;
    this.metrics = metrics;
    this.backoff =
        new ExponentialBackoff(options.getInitialRetryBackoff(), options.getMaxRetryBackoff());
    metrics.registerGauges(() -> inFlight, () -> pendingCount);
  }

  @Override
  public void write(T element, Context context) throws IOException, InterruptedException {
    checkFatal();
    if (closed) {
      throw new IOException("MqttSinkWriter is closed");
    }

    final String topic;
    final byte[] payload;
    final Object key;
    final Map<String, String> userProperties;
    try {
      topic = topicSelector.selectTopic(element);
      payload = serializationSchema.serialize(element);
      key = keySelector == null ? null : keySelector.getKey(element);
      userProperties = selectUserProperties(element);
    } catch (Exception e) {
      throw new IOException(
          "Failed to serialize record or select its MQTT topic or user properties", e);
    }

    validateTopic(topic);
    if (payload == null) {
      throw new IOException("SerializationSchema returned a null payload for topic " + topic);
    }
    validateUserProperties(userProperties, topic);

    Pending pending =
        new Pending(
            new PublishRequest(
                topic, payload, options.getQos().level(), options.isRetained(), userProperties),
            key);

    List<Pending> toSend;
    lock.lock();
    try {
      while (!closed && pendingCount >= options.getMaxPending()) {
        if (options.getOverflowStrategy() == OverflowStrategy.DROP) {
          metrics.dropped.inc();
          LOG.warn(
              "Pending queue is full ({} records); dropping record for topic {}",
              options.getMaxPending(),
              topic);
          return;
        }
        notFull.await();
        checkFatal();
      }
      if (closed) {
        throw new IOException("MqttSinkWriter is closed");
      }
      pendingCount++;
      enqueueLocked(pending);
      toSend = selectDispatchableLocked();
    } finally {
      lock.unlock();
    }
    dispatch(toSend);
  }

  @Override
  public void flush(boolean endOfInput) throws IOException, InterruptedException {
    long deadline = System.nanoTime() + options.getFlushTimeout().toNanos();
    lock.lock();
    try {
      while (pendingCount > 0 && fatalError == null) {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
          break;
        }
        drained.awaitNanos(remaining);
      }
      if (pendingCount > 0 && fatalError == null) {
        metrics.flushTimeout.inc();
        if (endOfInput) {
          // At end-of-input there is no recovery: a timed-out flush means permanent data loss,
          // so the job must fail rather than complete successfully with records missing.
          throw new IOException(
              "Flush timed out at the end of the input with "
                  + pendingCount
                  + " record(s) still pending. The job must fail because those records cannot"
                  + " be recovered via checkpoint replay.");
        }
        LOG.warn(
            "Flush timed out with {} record(s) still pending; the checkpoint proceeds "
                + "and those records are replayed on recovery",
            pendingCount);
      }
    } finally {
      lock.unlock();
    }
    checkFatal();
  }

  @Override
  public void close() throws Exception {
    // Flush before setting closed: records still backing off must get their retry, otherwise the
    // final flush is guaranteed to time out for them.
    IOException flushError = null;
    try {
      flush(true);
    } catch (IOException e) {
      flushError = e;
    } catch (InterruptedException e) {
      // Job cancellation interrupts the task thread here; the client and the scheduler still have
      // to be released before the interrupt is rethrown.
      Thread.currentThread().interrupt();
    }

    lock.lock();
    try {
      closed = true;
      notFull.signalAll();
      drained.signalAll();
    } finally {
      lock.unlock();
    }

    retryScheduler.shutdownNow();
    try {
      client.disconnect().get(options.getFlushTimeout().toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (Exception e) {
      LOG.debug("MQTT disconnect did not complete cleanly", e);
    } finally {
      client.close();
    }

    if (flushError != null) {
      throw flushError;
    }
  }

  /**
   * Resolves the user properties for one record. The selector is called once per record and its
   * result is copied: the request outlives this call while retries are pending, so a selector that
   * keeps mutating its returned map must not be able to change a published message.
   */
  private Map<String, String> selectUserProperties(T element) throws Exception {
    if (userPropertiesSelector == null) {
      return options.getUserProperties();
    }
    Map<String, String> selected = userPropertiesSelector.selectUserProperties(element);
    if (selected == null || selected.isEmpty()) {
      return Collections.emptyMap();
    }
    return Collections.unmodifiableMap(new LinkedHashMap<>(selected));
  }

  /**
   * Rejects null entries before the record reaches the client, where they would surface as an
   * unrelated encoding error. The MQTT 5 wire format carries UTF-8 strings, not nulls, and a
   * silently dropped property is harder to debug than a failed record.
   */
  private void validateUserProperties(Map<String, String> properties, String topic)
      throws IOException {
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      if (entry.getKey() == null) {
        throw new IOException("UserPropertiesSelector returned a null key for topic " + topic);
      }
      if (entry.getValue() == null) {
        throw new IOException(
            "UserPropertiesSelector returned a null value for user property '"
                + entry.getKey()
                + "' on topic "
                + topic);
      }
    }
  }

  private void validateTopic(String topic) throws IOException {
    if (topic == null || topic.isEmpty()) {
      throw new IOException("TopicSelector returned a null or empty topic");
    }
    if (topic.indexOf('+') >= 0 || topic.indexOf('#') >= 0) {
      throw new IOException(
          "TopicSelector returned a topic with an MQTT wildcard, which cannot be "
              + "published to: "
              + topic);
    }
    // A UTF-16 char takes at most 3 UTF-8 bytes (a surrogate pair, 2 chars, takes 4), so a topic
    // below MAX_TOPIC_BYTES / 3 chars is within the limit without encoding it.
    if (topic.length() * 3 > MAX_TOPIC_BYTES
        && topic.getBytes(StandardCharsets.UTF_8).length > MAX_TOPIC_BYTES) {
      throw new IOException("Topic exceeds the MQTT limit of 65535 UTF-8 bytes: " + topic);
    }
  }

  private void enqueueLocked(Pending pending) {
    if (pending.key == null) {
      waiting.add(pending);
      return;
    }
    lanes.computeIfAbsent(pending.key, ignored -> new ArrayDeque<>()).add(pending);
    if (!busyKeys.contains(pending.key)) {
      readyKeys.add(pending.key);
    }
  }

  private List<Pending> selectDispatchableLocked() {
    List<Pending> dispatchable = new ArrayList<>();
    while (inFlight < options.getMaxInFlight()) {
      Pending pending = pollReadyLocked();
      if (pending == null) {
        break;
      }
      if (pending.firstAttemptNanos == 0L) {
        pending.firstAttemptNanos = System.nanoTime();
      }
      pending.attempt++;
      inFlight++;
      dispatchable.add(pending);
    }
    return dispatchable;
  }

  private Pending pollReadyLocked() {
    if (keySelector != null) {
      Pending keyed = pollReadyKeyLocked();
      if (keyed != null) {
        return keyed;
      }
    }
    // A KeySelector may return null; such records have no ordering constraint and wait in the
    // shared queue, so the keyed path must still drain it.
    return waiting.poll();
  }

  private Pending pollReadyKeyLocked() {
    Iterator<Object> iterator = readyKeys.iterator();
    while (iterator.hasNext()) {
      Object key = iterator.next();
      iterator.remove();
      Deque<Pending> lane = lanes.get(key);
      if (lane == null || lane.isEmpty()) {
        continue;
      }
      Pending pending = lane.poll();
      busyKeys.add(key);
      if (lane.isEmpty()) {
        lanes.remove(key);
      }
      return pending;
    }
    return null;
  }

  private void dispatch(List<Pending> pendingRecords) {
    for (Pending pending : pendingRecords) {
      CompletableFuture<?> future;
      try {
        future = client.publish(pending.request);
      } catch (RuntimeException e) {
        // onPublishComplete() dispatches the next batch, so calling it inline would nest one stack
        // frame per record and overflow the stack on a long queue. The scheduler is the same
        // thread the asynchronous path uses.
        try {
          retryScheduler.execute(() -> onPublishComplete(pending, e));
        } catch (RejectedExecutionException rejected) {
          onPublishComplete(pending, e);
        }
        continue;
      }
      // Complete asynchronously so an already-completed future cannot recurse into
      // dispatch() on the calling thread.
      future.whenCompleteAsync(
          (ignored, error) -> onPublishComplete(pending, error), retryScheduler);
    }
  }

  private void onPublishComplete(Pending pending, Throwable error) {
    List<Pending> toSend;
    lock.lock();
    try {
      inFlight--;
      if (error == null) {
        metrics.sent.inc();
        pendingCount--;
        finishKeyLocked(pending);
        signalLocked();
      } else if (MqttFailureClassifier.isRetryable(error) && shouldRetryLocked(pending)) {
        metrics.retried.inc();
        scheduleRetryLocked(pending);
      } else {
        pendingCount--;
        finishKeyLocked(pending);
        handleTerminalFailureLocked(pending, error);
        signalLocked();
      }
      toSend = selectDispatchableLocked();
    } finally {
      lock.unlock();
    }
    dispatch(toSend);
  }

  private boolean shouldRetryLocked(Pending pending) {
    if (!options.getFailurePolicy().allowsRetry()) {
      return false;
    }
    if (pending.attempt >= MAX_ATTEMPTS) {
      return false;
    }
    long elapsed = System.nanoTime() - pending.firstAttemptNanos;
    return elapsed < options.getFailurePolicy().getRetryBudget().toNanos();
  }

  private void scheduleRetryLocked(Pending pending) {
    long delayMillis = backoff.delayMillis(pending.attempt);
    try {
      retryScheduler.schedule(() -> retry(pending), delayMillis, TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      pendingCount--;
      finishKeyLocked(pending);
      handleTerminalFailureLocked(pending, e);
      signalLocked();
    }
  }

  private void retry(Pending pending) {
    List<Pending> toSend;
    lock.lock();
    try {
      if (closed) {
        // The writer was shut down between the failure and the backoff elapsing. The record is
        // lost, so it must show up in the dropped metric instead of vanishing silently.
        pendingCount--;
        finishKeyLocked(pending);
        metrics.dropped.inc();
        LOG.warn(
            "Dropping record for topic {} because the writer closed while it was backing off",
            pending.request.getTopic());
        signalLocked();
        toSend = Collections.emptyList();
      } else {
        requeueRetryLocked(pending);
        toSend = selectDispatchableLocked();
      }
    } finally {
      lock.unlock();
    }
    dispatch(toSend);
  }

  /**
   * Puts a retried record back in line. A keyed record keeps its slot in {@code busyKeys} while
   * backing off, so records of the same key enqueued in the meantime cannot overtake it; it is
   * re-inserted at the head of the lane when the backoff elapses.
   */
  private void requeueRetryLocked(Pending pending) {
    if (pending.key == null) {
      waiting.addLast(pending);
      return;
    }
    lanes.computeIfAbsent(pending.key, ignored -> new ArrayDeque<>()).addFirst(pending);
    busyKeys.remove(pending.key);
    readyKeys.add(pending.key);
  }

  private void finishKeyLocked(Pending pending) {
    if (pending.key == null) {
      return;
    }
    busyKeys.remove(pending.key);
    Deque<Pending> lane = lanes.get(pending.key);
    if (lane != null && !lane.isEmpty()) {
      readyKeys.add(pending.key);
    }
  }

  private void handleTerminalFailureLocked(Pending pending, Throwable error) {
    FailurePolicy policy = options.getFailurePolicy();
    if (policy.dropsOnExhaustion()) {
      metrics.dropped.inc();
      LOG.warn(
          "Dropping record for topic {} after {} attempt(s): {}",
          pending.request.getTopic(),
          pending.attempt,
          error.toString());
      return;
    }
    metrics.failed.inc();
    if (fatalError == null) {
      fatalError = error;
      LOG.error(
          "MQTT sink failed permanently while publishing to topic {}",
          pending.request.getTopic(),
          error);
    }
    drained.signalAll();
    notFull.signalAll();
  }

  private void signalLocked() {
    notFull.signalAll();
    if (pendingCount == 0) {
      drained.signalAll();
    }
  }

  private void checkFatal() throws IOException {
    Throwable error = fatalError;
    if (error != null) {
      throw new IOException("MQTT sink failed: " + error.getMessage(), error);
    }
  }

  private static final class Pending {

    private final PublishRequest request;
    private final Object key;

    private int attempt;
    private long firstAttemptNanos;

    private Pending(PublishRequest request, Object key) {
      this.request = request;
      this.key = key;
    }
  }
}

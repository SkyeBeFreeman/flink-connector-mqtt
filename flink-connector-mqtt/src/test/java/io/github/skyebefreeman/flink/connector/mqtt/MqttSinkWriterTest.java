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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import io.github.skyebefreeman.flink.connector.mqtt.internal.MqttClientFacade;
import io.github.skyebefreeman.flink.connector.mqtt.internal.MqttSinkMetrics;
import io.github.skyebefreeman.flink.connector.mqtt.internal.PublishRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.SimpleCounter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Test for {@link MqttSinkWriter}.
 *
 * @author Haotian Zhang
 */
class MqttSinkWriterTest {

  private ScheduledExecutorService scheduler;

  @BeforeEach
  void setUp() {
    scheduler = Executors.newSingleThreadScheduledExecutor();
  }

  @AfterEach
  void tearDown() {
    scheduler.shutdownNow();
  }

  @Test
  void publishesEachRecordToTheSelectedTopic() throws Exception {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer = writer(options(), client, null);

    writer.write("alpha", null);
    writer.write("beta", null);

    awaitUntil("both records are published", () -> client.published.size() == 2);
    assertThat(client.topics()).containsExactly("t/alpha", "t/beta");
    assertThat(client.payloads()).containsExactly("alpha", "beta");
    assertThat(client.requests.get(0).getQos()).isEqualTo(1);
    assertThat(client.requests.get(0).isRetained()).isFalse();
  }

  @Test
  void neverExceedsMaxInFlight() throws Exception {
    FakeClient client = FakeClient.manual();
    MqttSinkWriter<String> writer =
        writer(options().setMaxInFlight(2).setMaxPending(32), client, null);

    for (int i = 0; i < 5; i++) {
      writer.write("r" + i, null);
    }
    awaitUntil("two publishes are in flight", () -> client.published.size() == 2);
    Thread.sleep(50);
    assertThat(client.published).hasSize(2);

    client.acknowledge(0);
    awaitUntil("a third publish starts", () -> client.published.size() == 3);
  }

  @Test
  void retriesRetryableFailureAndCountsIt() throws Exception {
    FakeClient client = FakeClient.manual();
    MqttSinkMetrics metrics = newMetrics();
    MqttSinkWriter<String> writer = writer(options(), client, null, metrics);

    writer.write("alpha", null);
    awaitUntil("first attempt is published", () -> client.published.size() == 1);
    client.fail(0, new TimeoutException("broker did not acknowledge"));

    awaitUntil("the record is retried", () -> client.published.size() == 2);
    client.acknowledge(1);

    awaitUntil("the record is sent", () -> metrics.sent.getCount() == 1);
    assertThat(metrics.retried.getCount()).isEqualTo(1);
    assertThat(metrics.dropped.getCount()).isZero();
    assertThat(metrics.failed.getCount()).isZero();
  }

  @Test
  void dropsRecordOnceTheRetryBudgetIsExhausted() throws Exception {
    FakeClient client = FakeClient.failingWith(new TimeoutException("down"));
    MqttSinkMetrics metrics = newMetrics();
    MqttSinkWriter<String> writer =
        writer(
            options().setFailurePolicy(FailurePolicy.retryThenDrop(Duration.ofMillis(120))),
            client,
            null,
            metrics);

    writer.write("alpha", null);

    awaitUntil("the record is dropped", () -> metrics.dropped.getCount() == 1);
    assertThat(metrics.failed.getCount()).isZero();
    assertThat(metrics.retried.getCount()).isPositive();
    // A drop is not a task failure: flushing after it must succeed.
    writer.flush(false);
  }

  @Test
  void failsTheTaskOnceTheRetryBudgetIsExhausted() throws Exception {
    FakeClient client = FakeClient.failingWith(new TimeoutException("down"));
    MqttSinkMetrics metrics = newMetrics();
    MqttSinkWriter<String> writer =
        writer(
            options().setFailurePolicy(FailurePolicy.retryThenFail(Duration.ofMillis(120))),
            client,
            null,
            metrics);

    writer.write("alpha", null);

    awaitUntil("the failure is recorded", () -> metrics.failed.getCount() == 1);
    assertThat(metrics.dropped.getCount()).isZero();
    assertThatThrownBy(() -> writer.flush(false)).isInstanceOf(IOException.class);
    assertThatThrownBy(() -> writer.write("beta", null)).isInstanceOf(IOException.class);
  }

  @Test
  void doesNotRetryNonRetryableFailures() throws Exception {
    FakeClient client = FakeClient.failingWith(new IllegalArgumentException("invalid topic"));
    MqttSinkMetrics metrics = newMetrics();
    MqttSinkWriter<String> writer =
        writer(
            options().setFailurePolicy(FailurePolicy.retryThenDrop(Duration.ofSeconds(30))),
            client,
            null,
            metrics);

    writer.write("alpha", null);

    awaitUntil("the record is dropped", () -> metrics.dropped.getCount() == 1);
    assertThat(metrics.retried.getCount()).isZero();
    assertThat(client.published).hasSize(1);
  }

  @Test
  void failPolicyFailsWithoutRetrying() throws Exception {
    FakeClient client = FakeClient.failingWith(new TimeoutException("down"));
    MqttSinkMetrics metrics = newMetrics();
    MqttSinkWriter<String> writer =
        writer(options().setFailurePolicy(FailurePolicy.fail()), client, null, metrics);

    writer.write("alpha", null);

    awaitUntil("the failure is recorded", () -> metrics.failed.getCount() == 1);
    assertThat(metrics.retried.getCount()).isZero();
    assertThat(client.published).hasSize(1);
  }

  @Test
  void perKeySingleFlightKeepsRecordsOfAKeyInOrder() throws Exception {
    FakeClient client = FakeClient.manual();
    MqttSinkWriter<String> writer =
        writer(
            options().setMaxInFlight(8),
            client,
            (KeySelector<String, String>) r -> r.substring(0, 1));

    writer.write("a1", null);
    writer.write("a2", null);
    writer.write("b1", null);

    awaitUntil("one record per key is in flight", () -> client.published.size() == 2);
    Thread.sleep(50);
    assertThat(client.payloads()).containsExactly("a1", "b1");

    client.acknowledge(0);
    awaitUntil("a2 follows a1", () -> client.published.size() == 3);
    assertThat(client.payloads()).containsExactly("a1", "b1", "a2");
  }

  @Test
  void retriedKeyedRecordIsNotOvertakenByLaterRecordsOfTheSameKey() throws Exception {
    FakeClient client = FakeClient.manual();
    MqttSinkWriter<String> writer =
        writer(
            options()
                .setMaxInFlight(8)
                .setInitialRetryBackoff(Duration.ofMillis(300))
                .setMaxRetryBackoff(Duration.ofMillis(300)),
            client,
            (KeySelector<String, String>) r -> r.substring(0, 1));

    writer.write("a1", null);
    awaitUntil("a1 is published", () -> client.published.size() == 1);
    client.fail(0, new TimeoutException("down"));

    // Queued while a1 is backing off; it must not jump ahead of the retry.
    writer.write("a2", null);
    Thread.sleep(50);
    assertThat(client.payloads()).containsExactly("a1");

    awaitUntil("a1 is retried first", () -> client.published.size() == 2);
    assertThat(client.payloads()).containsExactly("a1", "a1");

    client.acknowledge(1);
    awaitUntil("a2 follows the retry", () -> client.published.size() == 3);
    assertThat(client.payloads()).containsExactly("a1", "a1", "a2");
  }

  @Test
  void flushWaitsForPendingPublishes() throws Exception {
    FakeClient client = FakeClient.manual();
    MqttSinkWriter<String> writer =
        writer(options().setFlushTimeout(Duration.ofSeconds(5)), client, null);

    writer.write("alpha", null);
    awaitUntil("the record is published", () -> client.published.size() == 1);

    CompletableFuture<Void> flushed = CompletableFuture.runAsync(() -> awaitFlush(writer));
    Thread.sleep(100);
    assertThat(flushed).isNotDone();

    client.acknowledge(0);
    flushed.get(5, TimeUnit.SECONDS);
  }

  @Test
  void flushGivesUpAfterTheConfiguredTimeout() throws Exception {
    FakeClient client = FakeClient.manual();
    MqttSinkMetrics metrics = newMetrics();
    MqttSinkWriter<String> writer =
        writer(options().setFlushTimeout(Duration.ofMillis(80)), client, null, metrics);

    writer.write("alpha", null);
    awaitUntil("the record is published", () -> client.published.size() == 1);

    long start = System.nanoTime();
    writer.flush(false);
    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

    assertThat(elapsedMillis).isGreaterThanOrEqualTo(50);
    assertThat(metrics.flushTimeout.getCount()).isEqualTo(1);
    assertThat(metrics.sent.getCount()).isZero();
  }

  @Test
  void dropsNewRecordsWhenPendingQueueOverflows() throws Exception {
    FakeClient client = FakeClient.manual();
    MqttSinkMetrics metrics = newMetrics();
    MqttSinkWriter<String> writer =
        writer(
            options().setMaxInFlight(1).setMaxPending(2).setOverflowStrategy(OverflowStrategy.DROP),
            client,
            null,
            metrics);

    for (int i = 0; i < 5; i++) {
      writer.write("r" + i, null);
    }

    assertThat(metrics.dropped.getCount()).isEqualTo(3);
    assertThat(client.published).hasSize(1);
  }

  @Test
  void closeFlushesDisconnectsAndClosesTheClient() throws Exception {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer = writer(options(), client, null);

    writer.write("alpha", null);
    writer.close();

    assertThat(client.published).hasSize(1);
    assertThat(client.disconnected).isTrue();
    assertThat(client.closed).isTrue();
  }

  @Test
  void writeAfterCloseIsRejected() throws Exception {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer = writer(options(), client, null);

    writer.close();

    assertThatThrownBy(() -> writer.write("alpha", null))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("closed");
  }

  @Test
  void rejectsWildcardTopics() {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer =
        writer(
            client,
            element -> "filters/" + element + "+",
            element -> element.getBytes(StandardCharsets.UTF_8));

    assertThatThrownBy(() -> writer.write("x", null))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("wildcard");
    assertThat(client.published).isEmpty();
  }

  @Test
  void rejectsNullPayload() {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer = writer(client, element -> "topic", element -> null);

    assertThatThrownBy(() -> writer.write("x", null))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("null payload");
  }

  @Test
  void reportsSerializerFailuresAsIOException() {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer =
        writer(
            client,
            element -> "topic",
            element -> {
              throw new IllegalStateException("boom");
            });

    assertThatThrownBy(() -> writer.write("x", null))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("serialize")
        .hasCauseInstanceOf(IllegalStateException.class);
  }

  @Test
  void propagatesUserPropertiesAndSettings() throws Exception {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer =
        writer(options().setQos(Qos.EXACTLY_ONCE).setRetained(true), client, null);

    writer.write("alpha", null);

    awaitUntil("the record is published", () -> client.published.size() == 1);
    assertThat(client.requests.get(0).getQos()).isEqualTo(2);
    assertThat(client.requests.get(0).isRetained()).isTrue();
  }

  @Test
  void resolvesUserPropertiesPerRecord() throws Exception {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer =
        writer(
            options().setMqttVersion(MqttVersion.MQTT_5),
            client,
            null,
            newMetrics(),
            element -> Collections.singletonMap("$__messageId", element));

    writer.write("m1", null);
    writer.write("m2", null);

    awaitUntil("both records are published", () -> client.published.size() == 2);
    assertThat(client.requests.get(0).getUserProperties()).containsEntry("$__messageId", "m1");
    assertThat(client.requests.get(1).getUserProperties()).containsEntry("$__messageId", "m2");
  }

  @Test
  void publishesWithoutUserPropertiesWhenSelectorReturnsNull() throws Exception {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer =
        writer(
            options().setMqttVersion(MqttVersion.MQTT_5),
            client,
            null,
            newMetrics(),
            element -> null);

    writer.write("alpha", null);

    awaitUntil("the record is published", () -> client.published.size() == 1);
    assertThat(client.requests.get(0).getUserProperties()).isEmpty();
  }

  @Test
  void reportsUserPropertiesSelectorFailuresAsIOException() {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer =
        writer(
            options().setMqttVersion(MqttVersion.MQTT_5),
            client,
            null,
            newMetrics(),
            element -> {
              throw new IllegalStateException("boom");
            });

    assertThatThrownBy(() -> writer.write("alpha", null))
        .isInstanceOf(IOException.class)
        .hasCauseInstanceOf(IllegalStateException.class);
  }

  @Test
  void rejectsUserPropertiesWithANullValue() {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer =
        writer(
            options().setMqttVersion(MqttVersion.MQTT_5),
            client,
            null,
            newMetrics(),
            element -> Collections.singletonMap("source", null));

    assertThatThrownBy(() -> writer.write("alpha", null))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("'source'")
        .hasMessageContaining("t/alpha");
    assertThat(client.published).isEmpty();
  }

  @Test
  void rejectsUserPropertiesWithANullKey() {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer =
        writer(
            options().setMqttVersion(MqttVersion.MQTT_5),
            client,
            null,
            newMetrics(),
            element -> Collections.singletonMap(null, "value"));

    assertThatThrownBy(() -> writer.write("alpha", null))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("null key")
        .hasMessageContaining("t/alpha");
    assertThat(client.published).isEmpty();
  }

  @Test
  void publishesRecordsWithoutAKeyWhenKeyOrderingIsEnabled() throws Exception {
    FakeClient client = FakeClient.autoAck();
    MqttSinkWriter<String> writer =
        writer(
            options(), client, (KeySelector<String, String>) r -> r.startsWith("k") ? "k" : null);

    writer.write("k1", null);
    writer.write("plain", null);

    awaitUntil("both records are published", () -> client.published.size() == 2);
    assertThat(client.payloads()).containsExactlyInAnyOrder("k1", "plain");
  }

  @Test
  void synchronousPublishErrorsDoNotRecurseOnTheDispatchStack() throws Exception {
    int records = 20_000;
    FakeClient client = FakeClient.syncFailAfter(1, new IllegalArgumentException("broker down"));
    MqttSinkMetrics metrics = newMetrics();
    MqttSinkWriter<String> writer =
        writer(
            options()
                .setMaxInFlight(1)
                .setMaxPending(records)
                .setFailurePolicy(FailurePolicy.retryThenDrop(Duration.ofSeconds(30))),
            client,
            null,
            metrics);

    writer.write("r0", null);
    awaitUntil("the first record is in flight", () -> client.published.size() == 1);
    for (int i = 1; i < records; i++) {
      writer.write("r" + i, null);
    }

    client.acknowledge(0);

    // Every queued record fails synchronously. They must all reach a terminal state instead of
    // the dispatch chain unwinding with one stack frame per record.
    awaitUntil(
        "every record is either sent or dropped",
        () -> metrics.sent.getCount() + metrics.dropped.getCount() == records);
  }

  @Test
  void closeStillReleasesTheClientWhenInterruptedWhileFlushing() throws Exception {
    FakeClient client = FakeClient.manual();
    MqttSinkWriter<String> writer =
        writer(options().setFlushTimeout(Duration.ofSeconds(30)), client, null);

    writer.write("alpha", null);
    awaitUntil("the record is published", () -> client.published.size() == 1);

    AtomicReference<Throwable> thrown = new AtomicReference<>();
    Thread closer =
        new Thread(
            () -> {
              try {
                writer.close();
              } catch (Throwable t) {
                thrown.set(t);
              }
            });
    closer.start();
    Thread.sleep(200);
    closer.interrupt();
    closer.join(10_000);

    assertThat(closer.isAlive()).isFalse();
    assertThat(thrown.get()).isNull();
    assertThat(client.disconnected).isTrue();
    assertThat(client.closed).isTrue();
  }

  @Test
  void closeLetsARecordInBackoffFinishInsteadOfDroppingIt() throws Exception {
    FakeClient client = FakeClient.autoAckAfter(1);
    MqttSinkMetrics metrics = newMetrics();
    MqttSinkWriter<String> writer =
        writer(
            options()
                .setInitialRetryBackoff(Duration.ofMillis(300))
                .setMaxRetryBackoff(Duration.ofMillis(300))
                .setFlushTimeout(Duration.ofSeconds(5)),
            client,
            null,
            metrics);

    writer.write("alpha", null);
    awaitUntil("the first attempt is published", () -> client.published.size() == 1);
    client.fail(0, new TimeoutException("transient"));

    writer.close();

    assertThat(client.published).hasSize(2);
    assertThat(metrics.sent.getCount()).isEqualTo(1);
    assertThat(metrics.dropped.getCount()).isZero();
  }

  @Test
  void flushAtEndOfInputFailsInsteadOfSilentlyLosingRecords() throws Exception {
    FakeClient client = FakeClient.manual();
    MqttSinkMetrics metrics = newMetrics();
    MqttSinkWriter<String> writer =
        writer(options().setFlushTimeout(Duration.ofMillis(80)), client, null, metrics);

    writer.write("alpha", null);
    awaitUntil("the record is published", () -> client.published.size() == 1);

    assertThatThrownBy(() -> writer.flush(true))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("end of the input");
    assertThat(metrics.flushTimeout.getCount()).isEqualTo(1);

    // An unfinished job is replayed from its checkpoint, so a timed-out flush is still not an
    // error there.
    writer.flush(false);
  }

  // --- helpers ---------------------------------------------------------------------------

  private MqttSinkWriter<String> writer(
      MqttSinkOptions.Builder options,
      MqttClientFacade client,
      KeySelector<String, ?> keySelector) {
    return writer(options, client, keySelector, newMetrics());
  }

  private MqttSinkWriter<String> writer(
      MqttSinkOptions.Builder options,
      MqttClientFacade client,
      KeySelector<String, ?> keySelector,
      MqttSinkMetrics metrics) {
    return writer(options, client, keySelector, metrics, null);
  }

  private MqttSinkWriter<String> writer(
      MqttSinkOptions.Builder options,
      MqttClientFacade client,
      KeySelector<String, ?> keySelector,
      MqttSinkMetrics metrics,
      UserPropertiesSelector<String> userPropertiesSelector) {
    return new MqttSinkWriter<>(
        options.build(),
        element -> "t/" + element,
        element -> element.getBytes(StandardCharsets.UTF_8),
        keySelector,
        userPropertiesSelector,
        client,
        scheduler,
        metrics);
  }

  private MqttSinkWriter<String> writer(
      MqttClientFacade client,
      TopicSelector<String> topicSelector,
      SerializationSchema<String> serializationSchema) {
    return new MqttSinkWriter<>(
        options().build(),
        topicSelector,
        serializationSchema,
        null,
        null,
        client,
        scheduler,
        newMetrics());
  }

  private static MqttSinkOptions.Builder options() {
    return new MqttSinkOptions.Builder()
        .setEndpoint("tcp://localhost:1883")
        .setInitialRetryBackoff(Duration.ofMillis(10))
        .setMaxRetryBackoff(Duration.ofMillis(20))
        .setFlushTimeout(Duration.ofSeconds(2));
  }

  private static MqttSinkMetrics newMetrics() {
    MetricGroup group = mock(MetricGroup.class);
    doAnswer(invocation -> new SimpleCounter()).when(group).counter(anyString());
    return new MqttSinkMetrics(group);
  }

  private static void awaitFlush(MqttSinkWriter<String> writer) {
    try {
      writer.flush(false);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private static void awaitUntil(String description, BooleanSupplier condition) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
    }
    fail("Timed out after 10s waiting until " + description);
  }

  /** Client double that records every PUBLISH and lets the test control acknowledgements. */
  private static final class FakeClient implements MqttClientFacade {

    private final List<PublishRequest> requests = new CopyOnWriteArrayList<>();
    private final List<String> published = new CopyOnWriteArrayList<>();
    private final List<CompletableFuture<Void>> acknowledgements = new CopyOnWriteArrayList<>();

    private boolean autoAck;
    private final Throwable alwaysFailWith;

    /** Number of publishes that succeed normally; every later call throws synchronously. */
    private int syncFailAfter = Integer.MAX_VALUE;

    private RuntimeException syncFailure;

    /** Publishes after this many auto-acknowledge instead of waiting for the test. */
    private int autoAckAfter = Integer.MAX_VALUE;

    private volatile boolean disconnected;
    private volatile boolean closed;

    private FakeClient(boolean autoAck, Throwable alwaysFailWith) {
      this.autoAck = autoAck;
      this.alwaysFailWith = alwaysFailWith;
    }

    static FakeClient autoAck() {
      return new FakeClient(true, null);
    }

    static FakeClient manual() {
      return new FakeClient(false, null);
    }

    static FakeClient failingWith(Throwable failure) {
      return new FakeClient(false, failure);
    }

    static FakeClient syncFailAfter(int publishes, RuntimeException failure) {
      FakeClient client = new FakeClient(false, null);
      client.syncFailAfter = publishes;
      client.syncFailure = failure;
      return client;
    }

    static FakeClient autoAckAfter(int publishes) {
      FakeClient client = new FakeClient(false, null);
      client.autoAckAfter = publishes;
      return client;
    }

    @Override
    public CompletableFuture<Void> connect() {
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> publish(PublishRequest request) {
      requests.add(request);
      String payload = new String(request.getPayload(), StandardCharsets.UTF_8);
      if (alwaysFailWith != null) {
        published.add(payload);
        CompletableFuture<Void> failed = new CompletableFuture<>();
        failed.completeExceptionally(alwaysFailWith);
        return failed;
      }
      if (requests.size() > syncFailAfter) {
        published.add(payload);
        throw syncFailure;
      }
      if (autoAck || requests.size() > autoAckAfter) {
        published.add(payload);
        return CompletableFuture.completedFuture(null);
      }
      // Register the acknowledgement before recording the publish: a test that observes the
      // publish and then acknowledges it must not race the registration.
      CompletableFuture<Void> acknowledgement = new CompletableFuture<>();
      acknowledgements.add(acknowledgement);
      published.add(payload);
      return acknowledgement;
    }

    void acknowledge(int index) {
      acknowledgements.get(index).complete(null);
    }

    void fail(int index, Throwable failure) {
      acknowledgements.get(index).completeExceptionally(failure);
    }

    List<String> payloads() {
      return published;
    }

    List<String> topics() {
      List<String> topics = new ArrayList<>();
      for (PublishRequest request : requests) {
        topics.add(request.getTopic());
      }
      return topics;
    }

    @Override
    public CompletableFuture<Void> disconnect() {
      disconnected = true;
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public void close() {
      closed = true;
    }
  }
}

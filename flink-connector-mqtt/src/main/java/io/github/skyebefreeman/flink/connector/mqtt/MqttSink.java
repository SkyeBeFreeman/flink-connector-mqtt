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

import io.github.skyebefreeman.flink.connector.mqtt.internal.MqttClientFacade;
import io.github.skyebefreeman.flink.connector.mqtt.internal.MqttClientFactory;
import io.github.skyebefreeman.flink.connector.mqtt.internal.MqttSinkMetrics;
import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.java.functions.KeySelector;

/**
 * Apache Flink sink that publishes records to MQTT.
 *
 * <p>Records are published with at-least-once semantics: the writer flushes pending publishes when
 * a checkpoint is triggered, and a restored job replays records from the last checkpoint.
 *
 * <pre>{@code
 * MqttSink<Event> sink = MqttSink.<Event>builder()
 *     .setEndpoint("tcp://broker:1883")
 *     .setTopicSelector(event -> "events/" + event.type())
 *     .setSerializationSchema(Event::toJsonBytes)
 *     .setQos(Qos.AT_LEAST_ONCE)
 *     .build();
 * }</pre>
 *
 * @param <T> type of the records written to the sink
 * @author Haotian Zhang
 */
@PublicEvolving
public class MqttSink<T> implements Sink<T> {

  private static final long serialVersionUID = 1L;

  private final MqttSinkOptions options;
  private final TopicSelector<T> topicSelector;
  private final SerializationSchema<T> serializationSchema;
  private final KeySelector<T, ?> keySelector;
  private final UserPropertiesSelector<T> userPropertiesSelector;

  MqttSink(
      MqttSinkOptions options,
      TopicSelector<T> topicSelector,
      SerializationSchema<T> serializationSchema,
      KeySelector<T, ?> keySelector,
      UserPropertiesSelector<T> userPropertiesSelector) {
    this.options = options;
    this.topicSelector = topicSelector;
    this.serializationSchema = serializationSchema;
    this.keySelector = keySelector;
    this.userPropertiesSelector = userPropertiesSelector;
  }

  /** Starts building a sink. */
  public static <T> MqttSinkBuilder<T> builder() {
    return new MqttSinkBuilder<>();
  }

  @Override
  public SinkWriter<T> createWriter(Sink.InitContext context) throws IOException {
    MqttSinkMetrics metrics = new MqttSinkMetrics(context.metricGroup());
    String clientId = clientId(context);

    MqttClientFacade client = MqttClientFactory.create(options, clientId, metrics);
    ScheduledExecutorService retryScheduler =
        Executors.newSingleThreadScheduledExecutor(
            runnable -> {
              Thread thread = new Thread(runnable, "mqtt-sink-retry-" + clientId);
              thread.setDaemon(true);
              return thread;
            });

    try {
      return new MqttSinkWriter<>(
          options,
          topicSelector,
          serializationSchema,
          keySelector,
          userPropertiesSelector,
          client,
          retryScheduler,
          metrics);
    } catch (RuntimeException e) {
      client.close();
      retryScheduler.shutdownNow();
      throw e;
    }
  }

  private String clientId(Sink.InitContext context) {
    // The random suffix keeps reconnecting or overlapping attempts from stealing each other's
    // session at the broker when a previous connection has not timed out yet.
    String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    return options.getClientIdPrefix() + context.getSubtaskId() + "-" + suffix;
  }
}

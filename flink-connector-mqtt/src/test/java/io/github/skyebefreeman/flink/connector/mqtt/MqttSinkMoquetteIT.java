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

import com.hivemq.client.mqtt.MqttGlobalPublishFilter;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt3.Mqtt3BlockingClient;
import com.hivemq.client.mqtt.mqtt3.Mqtt3Client;
import com.hivemq.client.mqtt.mqtt3.message.publish.Mqtt3Publish;
import io.moquette.broker.Server;
import io.moquette.broker.config.IConfig;
import io.moquette.broker.config.MemoryConfig;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * End-to-end tests against an embedded Moquette broker.
 *
 * <p>These run without Docker, so they cover the default path in every build.
 *
 * @author Haotian Zhang
 */
class MqttSinkMoquetteIT {

  private static final String HOST = "127.0.0.1";
  private static final Duration TIMEOUT = Duration.ofSeconds(20);

  private Server broker;
  private MemoryConfig config;
  private int port;
  private final List<AutoCloseable> resources = new ArrayList<>();

  @BeforeEach
  void startBroker() throws IOException {
    port = freePort();
    Properties properties = new Properties();
    properties.setProperty(IConfig.HOST_PROPERTY_NAME, HOST);
    properties.setProperty(IConfig.PORT_PROPERTY_NAME, Integer.toString(port));
    properties.setProperty(IConfig.ALLOW_ANONYMOUS_PROPERTY_NAME, "true");
    properties.setProperty(IConfig.PERSISTENCE_ENABLED_PROPERTY_NAME, "false");
    properties.setProperty(IConfig.ENABLE_TELEMETRY_NAME, "false");
    config = new MemoryConfig(properties);

    startBrokerWith(config);
  }

  @AfterEach
  void stopBroker() {
    for (AutoCloseable resource : resources) {
      try {
        resource.close();
      } catch (Exception ignored) {
        // Teardown must not mask the test failure.
      }
    }
    resources.clear();
    broker.stopServer();
  }

  @Test
  void publishesEachRecordToTheTopicChosenForIt() throws Exception {
    Mqtt3BlockingClient subscriber = subscribe("it/#");
    Mqtt3BlockingClient.Mqtt3Publishes publishes =
        subscriber.publishes(MqttGlobalPublishFilter.SUBSCRIBED);

    SinkWriter<String> writer = writer(builder -> {});
    writer.write("alpha:1", null);
    writer.write("beta:2", null);
    writer.write("alpha:3", null);
    writer.flush(false);

    List<Mqtt3Publish> received = drain(publishes, 3);
    assertThat(received).hasSize(3);

    Map<String, List<String>> byTopic = new LinkedHashMap<>();
    for (Mqtt3Publish publish : received) {
      byTopic
          .computeIfAbsent(publish.getTopic().toString(), ignored -> new ArrayList<>())
          .add(new String(publish.getPayloadAsBytes(), StandardCharsets.UTF_8));
    }
    assertThat(byTopic.get("it/alpha")).containsExactly("1", "3");
    assertThat(byTopic.get("it/beta")).containsExactly("2");
  }

  @Test
  void preservesPerKeyOrderWhenSingleFlightIsEnabled() throws Exception {
    Mqtt3BlockingClient subscriber = subscribe("it/#");
    Mqtt3BlockingClient.Mqtt3Publishes publishes =
        subscriber.publishes(MqttGlobalPublishFilter.SUBSCRIBED);

    SinkWriter<String> writer =
        writer(builder -> builder.setKeySelector(record -> record.substring(0, 1)));
    for (int i = 0; i < 10; i++) {
      writer.write("k0:" + i, null);
      writer.write("k1:" + i, null);
    }
    writer.flush(false);

    List<Mqtt3Publish> received = drain(publishes, 20);
    assertThat(received).hasSize(20);

    Map<String, List<String>> byTopic = new LinkedHashMap<>();
    for (Mqtt3Publish publish : received) {
      byTopic
          .computeIfAbsent(publish.getTopic().toString(), ignored -> new ArrayList<>())
          .add(new String(publish.getPayloadAsBytes(), StandardCharsets.UTF_8));
    }
    assertThat(byTopic.get("it/k0"))
        .containsExactly("0", "1", "2", "3", "4", "5", "6", "7", "8", "9");
    assertThat(byTopic.get("it/k1"))
        .containsExactly("0", "1", "2", "3", "4", "5", "6", "7", "8", "9");
  }

  @Test
  void recoversAndPublishesAfterTheBrokerRestarts() throws Exception {
    Mqtt3BlockingClient before = subscribe("it/#");
    Mqtt3BlockingClient.Mqtt3Publishes beforePublishes =
        before.publishes(MqttGlobalPublishFilter.SUBSCRIBED);

    SinkWriter<String> writer =
        writer(
            builder ->
                builder
                    .setFailurePolicy(FailurePolicy.retryThenFail(Duration.ofSeconds(60)))
                    .setFlushTimeout(Duration.ofSeconds(60)));

    writer.write("before:1", null);
    writer.flush(false);
    assertThat(drain(beforePublishes, 1)).hasSize(1);

    before.disconnect();
    broker.stopServer();
    Thread.sleep(300);
    startBrokerWith(config);

    Mqtt3BlockingClient after = subscribe("it/#");
    Mqtt3BlockingClient.Mqtt3Publishes afterPublishes =
        after.publishes(MqttGlobalPublishFilter.SUBSCRIBED);

    writer.write("after:2", null);
    writer.flush(false);

    List<Mqtt3Publish> received = drain(afterPublishes, 1);
    assertThat(received).hasSize(1);
    assertThat(new String(received.get(0).getPayloadAsBytes(), StandardCharsets.UTF_8))
        .isEqualTo("2");
    assertThat(received.get(0).getTopic().toString()).isEqualTo("it/after");

    writer.close();
  }

  // --- helpers ---------------------------------------------------------------------------

  private void startBrokerWith(MemoryConfig configuration) throws IOException {
    broker = new Server();
    broker.startServer(configuration);
  }

  private Mqtt3BlockingClient subscribe(String topicFilter) {
    Mqtt3BlockingClient client =
        Mqtt3Client.builder()
            .identifier("it-sub-" + UUID.randomUUID())
            .serverHost(HOST)
            .serverPort(port)
            .buildBlocking();
    client.connectWith().cleanSession(true).send();
    client.subscribeWith().topicFilter(topicFilter).qos(MqttQos.AT_LEAST_ONCE).send();
    resources.add(client::disconnect);
    return client;
  }

  private SinkWriter<String> writer(Consumer<MqttSinkBuilder<String>> customizer)
      throws IOException {
    MqttSinkBuilder<String> builder =
        MqttSink.<String>builder()
            .setEndpoint("tcp://" + HOST + ":" + port)
            .setClientIdPrefix("it-sink-")
            .setTopicSelector(record -> "it/" + record.substring(0, record.indexOf(':')))
            .setSerializationSchema(
                record ->
                    record.substring(record.indexOf(':') + 1).getBytes(StandardCharsets.UTF_8))
            .setQos(Qos.AT_LEAST_ONCE)
            .setInitialRetryBackoff(Duration.ofMillis(100))
            .setMaxRetryBackoff(Duration.ofSeconds(1))
            .setFlushTimeout(Duration.ofSeconds(20));
    customizer.accept(builder);

    SinkWriter<String> writer = builder.build().createWriter(SinkTestContext.create());
    resources.add(writer::close);
    return writer;
  }

  private static List<Mqtt3Publish> drain(
      Mqtt3BlockingClient.Mqtt3Publishes publishes, int expected) throws InterruptedException {
    List<Mqtt3Publish> received = new ArrayList<>();
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (received.size() < expected && System.nanoTime() < deadline) {
      java.util.Optional<Mqtt3Publish> publish =
          publishes.receive(100, java.util.concurrent.TimeUnit.MILLISECONDS);
      publish.ifPresent(received::add);
    }
    return received;
  }

  private static int freePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }
}

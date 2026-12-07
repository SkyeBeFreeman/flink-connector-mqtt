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
import com.hivemq.client.mqtt.mqtt5.Mqtt5BlockingClient;
import com.hivemq.client.mqtt.mqtt5.Mqtt5Client;
import com.hivemq.client.mqtt.mqtt5.datatypes.Mqtt5UserProperty;
import com.hivemq.client.mqtt.mqtt5.message.publish.Mqtt5Publish;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * MQTT 5 end-to-end test against EMQX in a container.
 *
 * <p>Moquette only speaks MQTT 3.1.1, so the MQTT 5 path (user properties, reason codes) needs a
 * broker that supports it. The test is skipped automatically when Docker is unavailable.
 *
 * @author Haotian Zhang
 */
@Testcontainers(disabledWithoutDocker = true)
class MqttSinkEmqxMqtt5IT {

  private static final int MQTT_PORT = 1883;

  @Container
  private static final GenericContainer<?> EMQX =
      new GenericContainer<>(DockerImageName.parse("emqx/emqx:5.8.0"))
          .withExposedPorts(MQTT_PORT)
          .waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(3)));

  private Mqtt5BlockingClient subscriber;
  private SinkWriter<String> writer;

  @AfterEach
  void tearDown() throws Exception {
    if (writer != null) {
      writer.close();
    }
    if (subscriber != null) {
      subscriber.disconnect();
    }
  }

  @Test
  void publishesWithUserPropertiesOverMqtt5() throws Exception {
    String host = EMQX.getHost();
    int port = EMQX.getMappedPort(MQTT_PORT);

    subscriber =
        Mqtt5Client.builder()
            .identifier("it5-sub-" + UUID.randomUUID())
            .serverHost(host)
            .serverPort(port)
            .buildBlocking();
    subscriber.connect();
    subscriber.subscribeWith().topicFilter("it5/#").qos(MqttQos.AT_LEAST_ONCE).send();
    Mqtt5BlockingClient.Mqtt5Publishes publishes =
        subscriber.publishes(MqttGlobalPublishFilter.SUBSCRIBED);

    Map<String, String> userProperties = new LinkedHashMap<>();
    userProperties.put("source", "flink-mqtt-connector");
    userProperties.put("job", "integration-test");

    MqttSink<String> sink =
        MqttSink.<String>builder()
            .setEndpoint("tcp://" + host + ":" + port)
            .setClientIdPrefix("it5-sink-")
            .setMqttVersion(MqttVersion.MQTT_5)
            .setUserProperties(userProperties)
            .setQos(Qos.AT_LEAST_ONCE)
            .setTopicSelector(record -> "it5/" + record.substring(0, record.indexOf(':')))
            .setSerializationSchema(
                record ->
                    record.substring(record.indexOf(':') + 1).getBytes(StandardCharsets.UTF_8))
            .build();
    writer = sink.createWriter(SinkTestContext.create());

    writer.write("alpha:first", null);
    writer.flush(false);

    Optional<Mqtt5Publish> received = publishes.receive(30, TimeUnit.SECONDS);
    assertThat(received).isPresent();

    Mqtt5Publish publish = received.get();
    assertThat(publish.getTopic().toString()).isEqualTo("it5/alpha");
    assertThat(new String(publish.getPayloadAsBytes(), StandardCharsets.UTF_8)).isEqualTo("first");
    assertThat(publish.getQos()).isEqualTo(MqttQos.AT_LEAST_ONCE);

    Map<String, List<String>> properties = userProperties(publish);
    assertThat(properties)
        .containsEntry("source", Collections.singletonList("flink-mqtt-connector"))
        .containsEntry("job", Collections.singletonList("integration-test"));
  }

  @Test
  void publishesPerRecordUserPropertiesOverMqtt5() throws Exception {
    String host = EMQX.getHost();
    int port = EMQX.getMappedPort(MQTT_PORT);

    subscriber =
        Mqtt5Client.builder()
            .identifier("it5-sub-" + UUID.randomUUID())
            .serverHost(host)
            .serverPort(port)
            .buildBlocking();
    subscriber.connect();
    subscriber.subscribeWith().topicFilter("it5/#").qos(MqttQos.AT_LEAST_ONCE).send();
    Mqtt5BlockingClient.Mqtt5Publishes publishes =
        subscriber.publishes(MqttGlobalPublishFilter.SUBSCRIBED);

    MqttSink<String> sink =
        MqttSink.<String>builder()
            .setEndpoint("tcp://" + host + ":" + port)
            .setClientIdPrefix("it5-sel-")
            .setMqttVersion(MqttVersion.MQTT_5)
            .setUserPropertiesSelector(
                record ->
                    Collections.singletonMap(
                        "$__messageId", record.substring(0, record.indexOf(':'))))
            .setQos(Qos.AT_LEAST_ONCE)
            .setTopicSelector(record -> "it5/" + record.substring(0, record.indexOf(':')))
            .setSerializationSchema(
                record ->
                    record.substring(record.indexOf(':') + 1).getBytes(StandardCharsets.UTF_8))
            .build();
    writer = sink.createWriter(SinkTestContext.create());

    writer.write("alpha:first", null);
    writer.write("beta:second", null);
    writer.flush(false);

    Map<String, String> messageIdByPayload = new LinkedHashMap<>();
    for (int i = 0; i < 2; i++) {
      Optional<Mqtt5Publish> received = publishes.receive(30, TimeUnit.SECONDS);
      assertThat(received).isPresent();

      Mqtt5Publish publish = received.get();
      String payload = new String(publish.getPayloadAsBytes(), StandardCharsets.UTF_8);
      List<String> messageIds = userProperties(publish).get("$__messageId");
      assertThat(messageIds).isNotNull().hasSize(1);
      messageIdByPayload.put(payload, messageIds.get(0));
    }
    assertThat(messageIdByPayload).containsEntry("first", "alpha").containsEntry("second", "beta");
    assertThat(messageIdByPayload.values()).doesNotHaveDuplicates();
  }

  private static Map<String, List<String>> userProperties(Mqtt5Publish publish) {
    Map<String, List<String>> properties = new LinkedHashMap<>();
    for (Mqtt5UserProperty property : publish.getUserProperties().asList()) {
      properties
          .computeIfAbsent(property.getName().toString(), ignored -> new ArrayList<>())
          .add(property.getValue().toString());
    }
    return properties;
  }
}

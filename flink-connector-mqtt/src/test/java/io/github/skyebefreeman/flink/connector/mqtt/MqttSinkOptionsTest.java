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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.Duration;
import java.util.Collections;
import org.junit.jupiter.api.Test;

/**
 * Test for {@link MqttSinkOptions}.
 *
 * @author Haotian Zhang
 */
class MqttSinkOptionsTest {

  private static MqttSinkOptions.Builder valid() {
    return new MqttSinkOptions.Builder().setEndpoint("tcp://localhost:1883");
  }

  @Test
  void appliesDocumentedDefaults() {
    MqttSinkOptions options = valid().build();

    assertThat(options.getMqttVersion()).isEqualTo(MqttVersion.MQTT_3_1_1);
    assertThat(options.getQos()).isEqualTo(Qos.AT_LEAST_ONCE);
    assertThat(options.isRetained()).isFalse();
    assertThat(options.getMaxInFlight()).isEqualTo(256);
    assertThat(options.getMaxPending()).isEqualTo(20_000);
    assertThat(options.getOverflowStrategy()).isEqualTo(OverflowStrategy.BLOCK);
    assertThat(options.getFlushTimeout()).isEqualTo(Duration.ofSeconds(30));
    assertThat(options.isAutomaticReconnect()).isTrue();
    assertThat(options.getFailurePolicy())
        .isEqualTo(FailurePolicy.retryThenFail(Duration.ofSeconds(30)));
  }

  @Test
  void exposesParsedEndpoint() {
    MqttSinkOptions options = valid().setEndpoint("ssl://broker:8884").build();

    assertThat(options.getBrokerHost()).isEqualTo("broker");
    assertThat(options.getBrokerPort()).isEqualTo(8884);
    assertThat(options.isTlsEnabled()).isTrue();
  }

  @Test
  void rejectsTlsConfigOnAPlaintextEndpoint() {
    assertThatThrownBy(() -> valid().setTlsConfig(TlsConfig.builder().build()).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("ssl://");

    MqttSinkOptions options =
        valid().setEndpoint("ssl://broker:8883").setTlsConfig(TlsConfig.builder().build()).build();
    assertThat(options.getTlsConfig()).isNotNull();
  }

  @Test
  void toStringNeverContainsThePassword() {
    MqttSinkOptions options = valid().setUsername("alice").setPassword("s3cret-pw").build();

    assertThat(options.toString()).contains("alice").doesNotContain("s3cret-pw");
    assertThat(options.getPassword()).isEqualTo("s3cret-pw");
  }

  @Test
  void rejectsMaxPendingBelowMaxInFlight() {
    assertThatThrownBy(() -> valid().setMaxInFlight(10).setMaxPending(9).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("maxPending");
  }

  @Test
  void rejectsNonPositiveMaxInFlight() {
    assertThatThrownBy(() -> valid().setMaxInFlight(0).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("maxInFlight");
  }

  @Test
  void rejectsNonPositiveDurations() {
    assertThatThrownBy(() -> valid().setFlushTimeout(Duration.ZERO).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("flushTimeout");
    assertThatThrownBy(() -> valid().setConnectTimeout(Duration.ofSeconds(-1)).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("connectTimeout");
  }

  @Test
  void rejectsMaxBackoffBelowInitialBackoff() {
    assertThatThrownBy(
            () ->
                valid()
                    .setInitialRetryBackoff(Duration.ofSeconds(2))
                    .setMaxRetryBackoff(Duration.ofSeconds(1))
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("maxRetryBackoff");
  }

  @Test
  void appliesTheHiveMqReconnectDelaysByDefault() {
    MqttSinkOptions options = valid().build();

    assertThat(options.getReconnectInitialDelay()).isEqualTo(Duration.ofSeconds(1));
    assertThat(options.getReconnectMaxDelay()).isEqualTo(Duration.ofSeconds(120));
  }

  @Test
  void rejectsInvalidReconnectDelays() {
    assertThatThrownBy(() -> valid().setReconnectInitialDelay(Duration.ZERO).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("reconnectInitialDelay");
    assertThatThrownBy(() -> valid().setReconnectMaxDelay(Duration.ofMillis(-1)).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("reconnectMaxDelay");
    assertThatThrownBy(
            () ->
                valid()
                    .setReconnectInitialDelay(Duration.ofSeconds(5))
                    .setReconnectMaxDelay(Duration.ofSeconds(4))
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("reconnectMaxDelay");
  }

  @Test
  void rejectsBlankClientIdPrefix() {
    assertThatThrownBy(() -> valid().setClientIdPrefix("   ").build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("clientIdPrefix");
  }

  @Test
  void userPropertiesRequireMqtt5() {
    assertThatThrownBy(() -> valid().setUserProperties(Collections.singletonMap("k", "v")).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("MQTT 5");

    MqttSinkOptions options =
        valid()
            .setMqttVersion(MqttVersion.MQTT_5)
            .setUserProperties(Collections.singletonMap("k", "v"))
            .build();
    assertThat(options.getUserProperties()).containsEntry("k", "v");
  }

  @Test
  void userPropertiesAreImmutable() {
    MqttSinkOptions options =
        valid()
            .setMqttVersion(MqttVersion.MQTT_5)
            .setUserProperties(Collections.singletonMap("k", "v"))
            .build();

    assertThatThrownBy(() -> options.getUserProperties().put("x", "y"))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  void survivesJavaSerialization() throws Exception {
    MqttSinkOptions options =
        valid()
            .setUsername("alice")
            .setPassword("pw")
            .setFailurePolicy(FailurePolicy.retryThenDrop(Duration.ofSeconds(5)))
            .setQos(Qos.EXACTLY_ONCE)
            .build();

    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(options);
    }
    MqttSinkOptions copy;
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      copy = (MqttSinkOptions) in.readObject();
    }

    assertThat(copy.getBrokerHost()).isEqualTo("localhost");
    assertThat(copy.getPassword()).isEqualTo("pw");
    assertThat(copy.getQos()).isEqualTo(Qos.EXACTLY_ONCE);
    assertThat(copy.getFailurePolicy())
        .isEqualTo(FailurePolicy.retryThenDrop(Duration.ofSeconds(5)));
  }
}

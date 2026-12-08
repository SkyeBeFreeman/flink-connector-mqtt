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

import java.time.Duration;
import java.util.Collections;
import org.junit.jupiter.api.Test;

/**
 * Test for {@link MqttSinkBuilder}.
 *
 * @author Haotian Zhang
 */
class MqttSinkBuilderTest {

  private static <T> MqttSinkBuilder<T> completeBuilder() {
    return MqttSink.<T>builder()
        .setEndpoint("tcp://localhost:1883")
        .setTopicSelector(element -> "topic")
        .setSerializationSchema(element -> new byte[0]);
  }

  @Test
  void buildsWithOnlyTheMandatorySettings() {
    assertThat(completeBuilder().build()).isNotNull();
  }

  @Test
  void requiresEndpoint() {
    assertThatThrownBy(
            () ->
                MqttSink.<String>builder()
                    .setTopicSelector(element -> "topic")
                    .setSerializationSchema(element -> new byte[0])
                    .build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("setEndpoint");
  }

  @Test
  void requiresTopicSelector() {
    assertThatThrownBy(
            () ->
                MqttSink.<String>builder()
                    .setEndpoint("tcp://localhost:1883")
                    .setSerializationSchema(element -> new byte[0])
                    .build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("setTopicSelector");
  }

  @Test
  void requiresSerializationSchema() {
    assertThatThrownBy(
            () ->
                MqttSink.<String>builder()
                    .setEndpoint("tcp://localhost:1883")
                    .setTopicSelector(element -> "topic")
                    .build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("setSerializationSchema");
  }

  @Test
  void rejectsNullMandatoryArguments() {
    assertThatThrownBy(() -> completeBuilder().setTopicSelector(null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> completeBuilder().setSerializationSchema(null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> completeBuilder().setQos(null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> completeBuilder().setFailurePolicy(null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> completeBuilder().setReconnectInitialDelay(null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> completeBuilder().setReconnectMaxDelay(null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void userPropertiesSelectorRequiresMqtt5() {
    UserPropertiesSelector<String> selector = element -> Collections.emptyMap();

    assertThatThrownBy(
            () ->
                MqttSinkBuilderTest.<String>completeBuilder()
                    .setUserPropertiesSelector(selector)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("MQTT 5");

    assertThat(
            MqttSinkBuilderTest.<String>completeBuilder()
                .setMqttVersion(MqttVersion.MQTT_5)
                .setUserPropertiesSelector(selector)
                .build())
        .isNotNull();
  }

  @Test
  void surfacesInvalidConfigurationAtBuildTime() {
    assertThatThrownBy(() -> completeBuilder().setMaxInFlight(0).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("maxInFlight");
    assertThatThrownBy(() -> completeBuilder().setEndpoint("ftp://nope").build())
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void builderReturnsItselfForChaining() {
    MqttSinkBuilder<String> builder = completeBuilder();

    assertThat(builder.setMaxInFlight(8)).isSameAs(builder);
    assertThat(builder.setQos(Qos.AT_MOST_ONCE)).isSameAs(builder);
    assertThat(builder.setFailurePolicy(FailurePolicy.fail())).isSameAs(builder);
    assertThat(builder.setFlushTimeout(Duration.ofSeconds(1))).isSameAs(builder);
    assertThat(builder.setReconnectInitialDelay(Duration.ofSeconds(2))).isSameAs(builder);
    assertThat(builder.setReconnectMaxDelay(Duration.ofSeconds(30))).isSameAs(builder);
  }
}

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

import com.hivemq.client.mqtt.lifecycle.MqttClientAutoReconnect;
import io.github.skyebefreeman.flink.connector.mqtt.internal.MqttClientFactory;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Test for {@link MqttClientFactory}.
 *
 * @author Haotian Zhang
 */
class MqttClientFactoryTest {

  @Test
  void mapsTheConfiguredDelaysToTheAutoReconnectListener() {
    MqttSinkOptions options =
        new MqttSinkOptions.Builder()
            .setEndpoint("tcp://localhost:1883")
            .setReconnectInitialDelay(Duration.ofSeconds(2))
            .setReconnectMaxDelay(Duration.ofSeconds(45))
            .build();

    MqttClientAutoReconnect autoReconnect = MqttClientFactory.autoReconnect(options);

    assertThat(autoReconnect.getInitialDelay(TimeUnit.MILLISECONDS)).isEqualTo(2_000L);
    assertThat(autoReconnect.getMaxDelay(TimeUnit.MILLISECONDS)).isEqualTo(45_000L);
  }

  @Test
  void keepsSubMillisecondDelaysInsteadOfTruncatingThemToZero() {
    MqttSinkOptions options =
        new MqttSinkOptions.Builder()
            .setEndpoint("tcp://localhost:1883")
            .setReconnectInitialDelay(Duration.ofNanos(500))
            .setReconnectMaxDelay(Duration.ofNanos(500))
            .build();

    MqttClientAutoReconnect autoReconnect = MqttClientFactory.autoReconnect(options);

    assertThat(autoReconnect.getInitialDelay(TimeUnit.NANOSECONDS)).isEqualTo(500L);
  }
}

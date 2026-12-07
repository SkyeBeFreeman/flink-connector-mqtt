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

package io.github.skyebefreeman.flink.connector.mqtt.internal;

import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt3.Mqtt3AsyncClient;
import com.hivemq.client.mqtt.mqtt3.Mqtt3Client;
import com.hivemq.client.mqtt.mqtt3.Mqtt3ClientBuilder;
import io.github.skyebefreeman.flink.connector.mqtt.MqttSinkOptions;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

/**
 * MQTT 3.1.1 implementation of {@link MqttClientFacade}.
 *
 * @author Haotian Zhang
 */
public final class Mqtt3ClientFacade implements MqttClientFacade {

  private final Mqtt3AsyncClient client;
  private final int keepAliveSeconds;

  private Mqtt3ClientFacade(Mqtt3AsyncClient client, int keepAliveSeconds) {
    this.client = client;
    this.keepAliveSeconds = keepAliveSeconds;
  }

  public static Mqtt3ClientFacade create(
      MqttSinkOptions options, String clientId, MqttSinkMetrics metrics) throws IOException {
    Mqtt3ClientBuilder builder =
        MqttClientFactory.configure(Mqtt3Client.builder(), options, clientId, metrics);

    // simpleAuth() is not part of MqttClientBuilderBase, so each version applies it itself.
    if (options.getUsername() != null) {
      String password = options.getPassword();
      byte[] passwordBytes =
          password == null ? new byte[0] : password.getBytes(StandardCharsets.UTF_8);
      builder =
          builder
              .simpleAuth()
              .username(options.getUsername())
              .password(passwordBytes)
              .applySimpleAuth();
    }

    return new Mqtt3ClientFacade(builder.buildAsync(), MqttClientFactory.keepAliveSeconds(options));
  }

  @Override
  public CompletableFuture<?> connect() {
    return client.connectWith().cleanSession(true).keepAlive(keepAliveSeconds).send();
  }

  @Override
  public CompletableFuture<?> publish(PublishRequest request) {
    return client
        .publishWith()
        .topic(request.getTopic())
        .payload(request.getPayload())
        .qos(MqttQos.fromCode(request.getQos()))
        .retain(request.isRetained())
        .send();
  }

  @Override
  public CompletableFuture<Void> disconnect() {
    return client.disconnect();
  }
}

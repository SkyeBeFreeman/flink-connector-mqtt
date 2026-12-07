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
import com.hivemq.client.mqtt.mqtt5.Mqtt5AsyncClient;
import com.hivemq.client.mqtt.mqtt5.Mqtt5Client;
import com.hivemq.client.mqtt.mqtt5.Mqtt5ClientBuilder;
import com.hivemq.client.mqtt.mqtt5.datatypes.Mqtt5UserProperties;
import com.hivemq.client.mqtt.mqtt5.datatypes.Mqtt5UserProperty;
import com.hivemq.client.mqtt.mqtt5.message.publish.Mqtt5PublishBuilder;
import com.hivemq.client.mqtt.mqtt5.message.publish.Mqtt5PublishResult;
import io.github.skyebefreeman.flink.connector.mqtt.MqttSinkOptions;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * MQTT 5.0 implementation of {@link MqttClientFacade}.
 *
 * @author Haotian Zhang
 */
public final class Mqtt5ClientFacade implements MqttClientFacade {

  private final Mqtt5AsyncClient client;
  private final int keepAliveSeconds;

  private Mqtt5ClientFacade(Mqtt5AsyncClient client, int keepAliveSeconds) {
    this.client = client;
    this.keepAliveSeconds = keepAliveSeconds;
  }

  public static Mqtt5ClientFacade create(
      MqttSinkOptions options, String clientId, MqttSinkMetrics metrics) throws IOException {
    Mqtt5ClientBuilder builder =
        MqttClientFactory.configure(Mqtt5Client.builder(), options, clientId, metrics);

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

    return new Mqtt5ClientFacade(builder.buildAsync(), MqttClientFactory.keepAliveSeconds(options));
  }

  @Override
  public CompletableFuture<?> connect() {
    return client.connectWith().cleanStart(true).keepAlive(keepAliveSeconds).send();
  }

  @Override
  public CompletableFuture<?> publish(PublishRequest request) {
    Mqtt5PublishBuilder.Send.Complete<CompletableFuture<Mqtt5PublishResult>> builder =
        client
            .publishWith()
            .topic(request.getTopic())
            .payload(request.getPayload())
            .qos(MqttQos.fromCode(request.getQos()))
            .retain(request.isRetained());

    // User properties are resolved per record by the writer; build Mqtt5UserProperties here so
    // the facade never reads sink-level config directly.
    Mqtt5UserProperties props = toUserProperties(request.getUserProperties());
    if (props != null) {
      builder = builder.userProperties(props);
    }

    return builder.send();
  }

  /** Returns {@code null} when there are no user properties, so {@link #publish} can skip them. */
  private static Mqtt5UserProperties toUserProperties(Map<String, String> properties) {
    if (properties.isEmpty()) {
      return null;
    }
    List<Mqtt5UserProperty> list = new ArrayList<>(properties.size());
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      list.add(Mqtt5UserProperty.of(entry.getKey(), entry.getValue()));
    }
    return Mqtt5UserProperties.of(list);
  }

  @Override
  public CompletableFuture<Void> disconnect() {
    return client.disconnect();
  }
}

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

import com.hivemq.client.mqtt.MqttClientBuilderBase;
import com.hivemq.client.mqtt.lifecycle.MqttClientAutoReconnect;
import io.github.skyebefreeman.flink.connector.mqtt.MqttSinkOptions;
import io.github.skyebefreeman.flink.connector.mqtt.MqttVersion;
import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Creates a connected {@link MqttClientFacade} for the configured protocol version.
 *
 * @author Haotian Zhang
 */
public final class MqttClientFactory {

  private MqttClientFactory() {}

  /**
   * Applies the settings both protocol versions share.
   *
   * <p>{@link MqttClientBuilderBase} is the common builder bound, so identity, transport, reconnect
   * and TLS setup have exactly one implementation; the facades only add their version-specific
   * connect flags and authentication.
   */
  static <B extends MqttClientBuilderBase<B>> B configure(
      B builder, MqttSinkOptions options, String clientId, MqttSinkMetrics metrics)
      throws IOException {
    B configured =
        builder
            .identifier(clientId)
            .serverHost(options.getBrokerHost())
            .serverPort(options.getBrokerPort());

    if (options.isAutomaticReconnect()) {
      configured.automaticReconnect(autoReconnect(options));
    }
    // The connected listener also fires for the first connection; only later ones are reconnects.
    AtomicBoolean firstConnection = new AtomicBoolean(true);
    configured.addConnectedListener(
        context -> {
          if (!firstConnection.compareAndSet(true, false)) {
            metrics.reconnect.inc();
          }
        });

    if (options.isTlsEnabled()) {
      configured = ClientTls.configure(configured, options.getTlsConfig());
    }
    return configured;
  }

  /**
   * Builds the reconnect listener from the configured bounds. Nanoseconds keep sub-millisecond
   * delays intact; converting to milliseconds first would silently turn them into zero.
   */
  public static MqttClientAutoReconnect autoReconnect(MqttSinkOptions options) {
    return MqttClientAutoReconnect.builder()
        .initialDelay(options.getReconnectInitialDelay().toNanos(), TimeUnit.NANOSECONDS)
        .maxDelay(options.getReconnectMaxDelay().toNanos(), TimeUnit.NANOSECONDS)
        .build();
  }

  /**
   * Converts the configured keep-alive to the whole seconds the MQTT wire format carries. A
   * sub-second keep-alive would truncate to 0, which some brokers treat as "disabled".
   */
  static int keepAliveSeconds(MqttSinkOptions options) {
    long seconds = options.getKeepAlive().getSeconds();
    return (int) Math.max(1L, Math.min(Integer.MAX_VALUE, seconds));
  }

  public static MqttClientFacade create(
      MqttSinkOptions options, String clientId, MqttSinkMetrics metrics) throws IOException {
    MqttClientFacade client =
        options.getMqttVersion() == MqttVersion.MQTT_5
            ? Mqtt5ClientFacade.create(options, clientId, metrics)
            : Mqtt3ClientFacade.create(options, clientId, metrics);

    try {
      client.connect().get(options.getConnectTimeout().toMillis(), TimeUnit.MILLISECONDS);
      return client;
    } catch (TimeoutException e) {
      client.close();
      throw new IOException(
          "Timed out connecting to MQTT broker after " + options.getConnectTimeout(), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      client.close();
      throw new IOException("Interrupted while connecting to MQTT broker", e);
    } catch (ExecutionException e) {
      client.close();
      Throwable cause = e.getCause() == null ? e : e.getCause();
      throw new IOException("Failed to connect to MQTT broker: " + cause.getMessage(), cause);
    } catch (RuntimeException e) {
      client.close();
      throw new IOException("Failed to connect to MQTT broker: " + e.getMessage(), e);
    }
  }
}

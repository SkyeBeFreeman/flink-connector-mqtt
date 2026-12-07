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

import java.util.concurrent.CompletableFuture;

/**
 * Minimal async MQTT client abstraction.
 *
 * <p>Only what the sink needs; exists so the writer can be tested against a fake without a broker.
 *
 * @author Haotian Zhang
 */
public interface MqttClientFacade extends AutoCloseable {

  /** Connects the client. The returned future fails when the connection cannot be established. */
  CompletableFuture<?> connect();

  /**
   * Publishes a message; the future completes when the broker has acknowledged it.
   *
   * <p>The completion value is the protocol-specific publish result, which the writer never reads.
   */
  CompletableFuture<?> publish(PublishRequest request);

  /** Sends DISCONNECT. */
  CompletableFuture<Void> disconnect();

  @Override
  default void close() {
    try {
      disconnect();
    } catch (RuntimeException ignored) {
      // The client is being torn down; nothing useful can be done with the failure.
    }
  }
}

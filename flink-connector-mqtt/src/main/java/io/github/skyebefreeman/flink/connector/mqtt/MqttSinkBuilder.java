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

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.java.functions.KeySelector;

/**
 * Builds an {@link MqttSink}.
 *
 * <p>Only {@link #setEndpoint(String)}, {@link #setTopicSelector(TopicSelector)} and {@link
 * #setSerializationSchema(SerializationSchema)} are mandatory; every other setting has a documented
 * default.
 *
 * @param <T> type of the records written to the sink
 * @author Haotian Zhang
 */
@PublicEvolving
public final class MqttSinkBuilder<T> {

  private final MqttSinkOptions.Builder options = new MqttSinkOptions.Builder();

  private TopicSelector<T> topicSelector;
  private SerializationSchema<T> serializationSchema;
  private KeySelector<T, ?> keySelector;
  private UserPropertiesSelector<T> userPropertiesSelector;

  MqttSinkBuilder() {}

  /**
   * Sets the broker address. Accepts {@code tcp://host:port}, {@code ssl://host:port} and the bare
   * {@code host:port} form. The default port is 1883 for plain TCP and 8883 for TLS.
   */
  public MqttSinkBuilder<T> setEndpoint(String endpoint) {
    options.setEndpoint(endpoint);
    return this;
  }

  /** Prefix for the client identifier; a subtask id and a random suffix are appended. */
  public MqttSinkBuilder<T> setClientIdPrefix(String clientIdPrefix) {
    options.setClientIdPrefix(clientIdPrefix);
    return this;
  }

  public MqttSinkBuilder<T> setUsername(String username) {
    options.setUsername(username);
    return this;
  }

  public MqttSinkBuilder<T> setPassword(String password) {
    options.setPassword(password);
    return this;
  }

  /** TLS material for {@code ssl://} endpoints. Without it the JVM default context is used. */
  public MqttSinkBuilder<T> setTlsConfig(TlsConfig tlsConfig) {
    options.setTlsConfig(tlsConfig);
    return this;
  }

  /** Selects MQTT 3.1.1 (default) or MQTT 5.0. User properties require MQTT 5.0. */
  public MqttSinkBuilder<T> setMqttVersion(MqttVersion mqttVersion) {
    options.setMqttVersion(mqttVersion);
    return this;
  }

  /** Chooses the topic for each record. Mandatory. */
  public MqttSinkBuilder<T> setTopicSelector(TopicSelector<T> topicSelector) {
    this.topicSelector = Objects.requireNonNull(topicSelector, "topicSelector");
    return this;
  }

  /** Serializes each record into the MQTT payload. Mandatory. */
  public MqttSinkBuilder<T> setSerializationSchema(SerializationSchema<T> serializationSchema) {
    this.serializationSchema = Objects.requireNonNull(serializationSchema, "serializationSchema");
    return this;
  }

  /** Publish QoS; defaults to {@link Qos#AT_LEAST_ONCE}. */
  public MqttSinkBuilder<T> setQos(Qos qos) {
    options.setQos(Objects.requireNonNull(qos, "qos"));
    return this;
  }

  /** Whether published messages are retained by the broker. Defaults to {@code false}. */
  public MqttSinkBuilder<T> setRetained(boolean retained) {
    options.setRetained(retained);
    return this;
  }

  /** User properties attached to every PUBLISH. Requires {@link MqttVersion#MQTT_5}. */
  public MqttSinkBuilder<T> setUserProperties(Map<String, String> userProperties) {
    options.setUserProperties(userProperties);
    return this;
  }

  /**
   * Computes the user properties per record. Requires {@link MqttVersion#MQTT_5}. When set, it
   * replaces {@link #setUserProperties(Map)}.
   */
  public MqttSinkBuilder<T> setUserPropertiesSelector(
      UserPropertiesSelector<T> userPropertiesSelector) {
    this.userPropertiesSelector =
        Objects.requireNonNull(userPropertiesSelector, "userPropertiesSelector");
    return this;
  }

  /** What to do when a record cannot be published. Defaults to retrying for 30s, then failing. */
  public MqttSinkBuilder<T> setFailurePolicy(FailurePolicy failurePolicy) {
    options.setFailurePolicy(Objects.requireNonNull(failurePolicy, "failurePolicy"));
    return this;
  }

  /** Maximum number of concurrently outstanding PUBLISH calls. Defaults to 256. */
  public MqttSinkBuilder<T> setMaxInFlight(int maxInFlight) {
    options.setMaxInFlight(maxInFlight);
    return this;
  }

  /**
   * Maximum number of records accepted but not yet acknowledged, including in-flight ones. Defaults
   * to 20,000.
   */
  public MqttSinkBuilder<T> setMaxPending(int maxPending) {
    options.setMaxPending(maxPending);
    return this;
  }

  /**
   * Behaviour when {@code maxPending} is reached. Defaults to {@link OverflowStrategy#BLOCK}, which
   * applies backpressure and never loses a record.
   */
  public MqttSinkBuilder<T> setOverflowStrategy(OverflowStrategy overflowStrategy) {
    options.setOverflowStrategy(Objects.requireNonNull(overflowStrategy, "overflowStrategy"));
    return this;
  }

  /** How long {@code flush()} waits for pending records before giving up. Defaults to 30s. */
  public MqttSinkBuilder<T> setFlushTimeout(Duration flushTimeout) {
    options.setFlushTimeout(Objects.requireNonNull(flushTimeout, "flushTimeout"));
    return this;
  }

  /** TCP connect timeout. Defaults to 10s. */
  public MqttSinkBuilder<T> setConnectTimeout(Duration connectTimeout) {
    options.setConnectTimeout(Objects.requireNonNull(connectTimeout, "connectTimeout"));
    return this;
  }

  /** MQTT keep-alive interval. Defaults to 60s. */
  public MqttSinkBuilder<T> setKeepAlive(Duration keepAlive) {
    options.setKeepAlive(Objects.requireNonNull(keepAlive, "keepAlive"));
    return this;
  }

  /** Whether the client reconnects automatically with exponential backoff. Defaults to true. */
  public MqttSinkBuilder<T> setAutomaticReconnect(boolean automaticReconnect) {
    options.setAutomaticReconnect(automaticReconnect);
    return this;
  }

  /**
   * First delay of the automatic reconnect backoff, before it starts doubling. Defaults to 1s.
   *
   * <p>Only used when {@link #setAutomaticReconnect(boolean)} is enabled.
   */
  public MqttSinkBuilder<T> setReconnectInitialDelay(Duration reconnectInitialDelay) {
    options.setReconnectInitialDelay(
        Objects.requireNonNull(reconnectInitialDelay, "reconnectInitialDelay"));
    return this;
  }

  /**
   * Upper bound of the automatic reconnect backoff. Defaults to 120s. The client caps the
   * exponential backoff at this value and adds up to 25% random jitter on top.
   *
   * <p>Only used when {@link #setAutomaticReconnect(boolean)} is enabled.
   */
  public MqttSinkBuilder<T> setReconnectMaxDelay(Duration reconnectMaxDelay) {
    options.setReconnectMaxDelay(Objects.requireNonNull(reconnectMaxDelay, "reconnectMaxDelay"));
    return this;
  }

  /** Initial delay of the per-record retry backoff. Defaults to 100ms. */
  public MqttSinkBuilder<T> setInitialRetryBackoff(Duration initialRetryBackoff) {
    options.setInitialRetryBackoff(
        Objects.requireNonNull(initialRetryBackoff, "initialRetryBackoff"));
    return this;
  }

  /** Upper bound of the per-record retry backoff. Defaults to 10s. */
  public MqttSinkBuilder<T> setMaxRetryBackoff(Duration maxRetryBackoff) {
    options.setMaxRetryBackoff(Objects.requireNonNull(maxRetryBackoff, "maxRetryBackoff"));
    return this;
  }

  /**
   * Enables per-key single-flight ordering: records with the same key are published strictly one
   * after another. The upstream stream should be keyed by the same key so that records of one key
   * land in the same sink subtask.
   */
  public MqttSinkBuilder<T> setKeySelector(KeySelector<T, ?> keySelector) {
    this.keySelector = Objects.requireNonNull(keySelector, "keySelector");
    return this;
  }

  /**
   * Builds the sink.
   *
   * @throws IllegalStateException if a mandatory setting is missing
   * @throws IllegalArgumentException if the configuration is invalid
   */
  public MqttSink<T> build() {
    if (topicSelector == null) {
      throw new IllegalStateException("setTopicSelector(...) is required");
    }
    if (serializationSchema == null) {
      throw new IllegalStateException("setSerializationSchema(...) is required");
    }
    if (!options.hasEndpoint()) {
      throw new IllegalStateException("setEndpoint(...) is required");
    }
    MqttSinkOptions built = options.build();
    if (userPropertiesSelector != null && built.getMqttVersion() != MqttVersion.MQTT_5) {
      throw new IllegalArgumentException(
          "userPropertiesSelector requires MQTT 5.0; configure setMqttVersion(MqttVersion.MQTT_5)");
    }
    return new MqttSink<>(
        built, topicSelector, serializationSchema, keySelector, userPropertiesSelector);
  }
}

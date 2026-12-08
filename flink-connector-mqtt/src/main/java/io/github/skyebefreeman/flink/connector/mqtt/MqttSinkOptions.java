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

import java.io.Serializable;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.flink.annotation.PublicEvolving;

/**
 * Immutable, serializable sink configuration. Produced by {@link MqttSinkBuilder#build()}.
 *
 * <p>The password never appears in {@link #toString()}.
 *
 * @author Haotian Zhang
 */
@PublicEvolving
public final class MqttSinkOptions implements Serializable {

  private static final long serialVersionUID = 1L;

  private final String endpoint;
  private final String clientIdPrefix;
  private final String username;
  private final String password;
  private final TlsConfig tlsConfig;
  private final MqttVersion mqttVersion;
  private final Qos qos;
  private final boolean retained;
  private final Map<String, String> userProperties;
  private final FailurePolicy failurePolicy;
  private final int maxInFlight;
  private final int maxPending;
  private final OverflowStrategy overflowStrategy;
  private final Duration flushTimeout;
  private final Duration connectTimeout;
  private final Duration keepAlive;
  private final boolean automaticReconnect;
  private final Duration reconnectInitialDelay;
  private final Duration reconnectMaxDelay;
  private final Duration initialRetryBackoff;
  private final Duration maxRetryBackoff;
  private final Endpoint parsedEndpoint;

  MqttSinkOptions(Builder builder) {
    this.endpoint = Objects.requireNonNull(builder.endpoint, "endpoint");
    this.parsedEndpoint = Endpoint.parse(builder.endpoint);
    // Accepting the combination would silently open a plaintext connection with credentials on it.
    if (builder.tlsConfig != null && !parsedEndpoint.isTls()) {
      throw new IllegalArgumentException(
          "tlsConfig requires a TLS endpoint (ssl://, tls:// or mqtts://) but the endpoint is '"
              + builder.endpoint
              + "'");
    }
    this.clientIdPrefix = Objects.requireNonNull(builder.clientIdPrefix, "clientIdPrefix");
    this.username = builder.username;
    this.password = builder.password;
    this.tlsConfig = builder.tlsConfig;
    this.mqttVersion = Objects.requireNonNull(builder.mqttVersion, "mqttVersion");
    this.qos = Objects.requireNonNull(builder.qos, "qos");
    this.retained = builder.retained;
    this.userProperties = Collections.unmodifiableMap(new LinkedHashMap<>(builder.userProperties));
    this.failurePolicy = Objects.requireNonNull(builder.failurePolicy, "failurePolicy");
    this.maxInFlight = builder.maxInFlight;
    this.maxPending = builder.maxPending;
    this.overflowStrategy = Objects.requireNonNull(builder.overflowStrategy, "overflowStrategy");
    this.flushTimeout = Objects.requireNonNull(builder.flushTimeout, "flushTimeout");
    this.connectTimeout = Objects.requireNonNull(builder.connectTimeout, "connectTimeout");
    this.keepAlive = Objects.requireNonNull(builder.keepAlive, "keepAlive");
    this.automaticReconnect = builder.automaticReconnect;
    this.reconnectInitialDelay =
        Objects.requireNonNull(builder.reconnectInitialDelay, "reconnectInitialDelay");
    this.reconnectMaxDelay = Objects.requireNonNull(builder.reconnectMaxDelay, "reconnectMaxDelay");
    this.initialRetryBackoff =
        Objects.requireNonNull(builder.initialRetryBackoff, "initialRetryBackoff");
    this.maxRetryBackoff = Objects.requireNonNull(builder.maxRetryBackoff, "maxRetryBackoff");
    validate();
  }

  private void validate() {
    if (clientIdPrefix.trim().isEmpty()) {
      throw new IllegalArgumentException("clientIdPrefix must not be blank");
    }
    if (maxInFlight < 1) {
      throw new IllegalArgumentException("maxInFlight must be at least 1, but was " + maxInFlight);
    }
    if (maxPending < maxInFlight) {
      throw new IllegalArgumentException(
          "maxPending ("
              + maxPending
              + ") must be greater than or equal to maxInFlight ("
              + maxInFlight
              + ")");
    }
    requirePositive(flushTimeout, "flushTimeout");
    requirePositive(connectTimeout, "connectTimeout");
    requirePositive(keepAlive, "keepAlive");
    requirePositive(reconnectInitialDelay, "reconnectInitialDelay");
    requirePositive(reconnectMaxDelay, "reconnectMaxDelay");
    if (reconnectMaxDelay.compareTo(reconnectInitialDelay) < 0) {
      throw new IllegalArgumentException(
          "reconnectMaxDelay ("
              + reconnectMaxDelay
              + ") must not be smaller than reconnectInitialDelay ("
              + reconnectInitialDelay
              + ")");
    }
    requirePositive(initialRetryBackoff, "initialRetryBackoff");
    requirePositive(maxRetryBackoff, "maxRetryBackoff");
    if (maxRetryBackoff.compareTo(initialRetryBackoff) < 0) {
      throw new IllegalArgumentException(
          "maxRetryBackoff ("
              + maxRetryBackoff
              + ") must not be smaller than initialRetryBackoff ("
              + initialRetryBackoff
              + ")");
    }
    if (!userProperties.isEmpty() && mqttVersion != MqttVersion.MQTT_5) {
      throw new IllegalArgumentException(
          "userProperties require MQTT 5.0; configure setMqttVersion(MqttVersion.MQTT_5)");
    }
    for (Map.Entry<String, String> entry : userProperties.entrySet()) {
      if (entry.getKey() == null || entry.getValue() == null) {
        throw new IllegalArgumentException("userProperties must not contain null keys or values");
      }
    }
  }

  private static void requirePositive(Duration duration, String name) {
    if (duration.isNegative() || duration.isZero()) {
      throw new IllegalArgumentException(name + " must be positive, but was " + duration);
    }
  }

  public String getEndpoint() {
    return endpoint;
  }

  public String getClientIdPrefix() {
    return clientIdPrefix;
  }

  public String getUsername() {
    return username;
  }

  public String getPassword() {
    return password;
  }

  public TlsConfig getTlsConfig() {
    return tlsConfig;
  }

  public String getBrokerHost() {
    return parsedEndpoint.getHost();
  }

  public int getBrokerPort() {
    return parsedEndpoint.getPort();
  }

  public boolean isTlsEnabled() {
    return parsedEndpoint.isTls();
  }

  public MqttVersion getMqttVersion() {
    return mqttVersion;
  }

  public Qos getQos() {
    return qos;
  }

  public boolean isRetained() {
    return retained;
  }

  public Map<String, String> getUserProperties() {
    return userProperties;
  }

  public FailurePolicy getFailurePolicy() {
    return failurePolicy;
  }

  public int getMaxInFlight() {
    return maxInFlight;
  }

  public int getMaxPending() {
    return maxPending;
  }

  public OverflowStrategy getOverflowStrategy() {
    return overflowStrategy;
  }

  public Duration getFlushTimeout() {
    return flushTimeout;
  }

  public Duration getConnectTimeout() {
    return connectTimeout;
  }

  public Duration getKeepAlive() {
    return keepAlive;
  }

  public boolean isAutomaticReconnect() {
    return automaticReconnect;
  }

  public Duration getReconnectInitialDelay() {
    return reconnectInitialDelay;
  }

  public Duration getReconnectMaxDelay() {
    return reconnectMaxDelay;
  }

  public Duration getInitialRetryBackoff() {
    return initialRetryBackoff;
  }

  public Duration getMaxRetryBackoff() {
    return maxRetryBackoff;
  }

  @Override
  public String toString() {
    return "MqttSinkOptions{"
        + "endpoint="
        + endpoint
        + ", clientIdPrefix="
        + clientIdPrefix
        + ", username="
        + username
        + ", password="
        + (password == null ? "null" : "***")
        + ", tlsConfig="
        + tlsConfig
        + ", mqttVersion="
        + mqttVersion
        + ", qos="
        + qos
        + ", retained="
        + retained
        + ", userProperties="
        + userProperties.keySet()
        + ", failurePolicy="
        + failurePolicy
        + ", maxInFlight="
        + maxInFlight
        + ", maxPending="
        + maxPending
        + ", overflowStrategy="
        + overflowStrategy
        + ", flushTimeout="
        + flushTimeout
        + ", connectTimeout="
        + connectTimeout
        + ", keepAlive="
        + keepAlive
        + ", automaticReconnect="
        + automaticReconnect
        + ", reconnectInitialDelay="
        + reconnectInitialDelay
        + ", reconnectMaxDelay="
        + reconnectMaxDelay
        + ", initialRetryBackoff="
        + initialRetryBackoff
        + ", maxRetryBackoff="
        + maxRetryBackoff
        + '}';
  }

  /** Mutable builder backing {@link MqttSinkBuilder}. */
  static final class Builder {

    private String endpoint;
    private String clientIdPrefix = "flink-mqtt-";
    private String username;
    private String password;
    private TlsConfig tlsConfig;
    private MqttVersion mqttVersion = MqttVersion.MQTT_3_1_1;
    private Qos qos = Qos.AT_LEAST_ONCE;
    private boolean retained;
    private Map<String, String> userProperties = new LinkedHashMap<>();
    private FailurePolicy failurePolicy = FailurePolicy.retryThenFail(Duration.ofSeconds(30));
    private int maxInFlight = 256;
    private int maxPending = 20_000;
    private OverflowStrategy overflowStrategy = OverflowStrategy.BLOCK;
    private Duration flushTimeout = Duration.ofSeconds(30);
    private Duration connectTimeout = Duration.ofSeconds(10);
    private Duration keepAlive = Duration.ofSeconds(60);
    private boolean automaticReconnect = true;
    // Mirrors the defaults of HiveMQ's MqttClientAutoReconnect.
    private Duration reconnectInitialDelay = Duration.ofSeconds(1);
    private Duration reconnectMaxDelay = Duration.ofSeconds(120);
    private Duration initialRetryBackoff = Duration.ofMillis(100);
    private Duration maxRetryBackoff = Duration.ofSeconds(10);

    Builder setEndpoint(String endpoint) {
      this.endpoint = endpoint;
      return this;
    }

    Builder setClientIdPrefix(String clientIdPrefix) {
      this.clientIdPrefix = clientIdPrefix;
      return this;
    }

    Builder setUsername(String username) {
      this.username = username;
      return this;
    }

    Builder setPassword(String password) {
      this.password = password;
      return this;
    }

    Builder setTlsConfig(TlsConfig tlsConfig) {
      this.tlsConfig = tlsConfig;
      return this;
    }

    Builder setMqttVersion(MqttVersion mqttVersion) {
      this.mqttVersion = mqttVersion;
      return this;
    }

    Builder setQos(Qos qos) {
      this.qos = qos;
      return this;
    }

    Builder setRetained(boolean retained) {
      this.retained = retained;
      return this;
    }

    Builder setUserProperties(Map<String, String> userProperties) {
      this.userProperties =
          userProperties == null ? new LinkedHashMap<>() : new LinkedHashMap<>(userProperties);
      return this;
    }

    Builder setFailurePolicy(FailurePolicy failurePolicy) {
      this.failurePolicy = failurePolicy;
      return this;
    }

    Builder setMaxInFlight(int maxInFlight) {
      this.maxInFlight = maxInFlight;
      return this;
    }

    Builder setMaxPending(int maxPending) {
      this.maxPending = maxPending;
      return this;
    }

    Builder setOverflowStrategy(OverflowStrategy overflowStrategy) {
      this.overflowStrategy = overflowStrategy;
      return this;
    }

    Builder setFlushTimeout(Duration flushTimeout) {
      this.flushTimeout = flushTimeout;
      return this;
    }

    Builder setConnectTimeout(Duration connectTimeout) {
      this.connectTimeout = connectTimeout;
      return this;
    }

    Builder setKeepAlive(Duration keepAlive) {
      this.keepAlive = keepAlive;
      return this;
    }

    Builder setAutomaticReconnect(boolean automaticReconnect) {
      this.automaticReconnect = automaticReconnect;
      return this;
    }

    Builder setReconnectInitialDelay(Duration reconnectInitialDelay) {
      this.reconnectInitialDelay = reconnectInitialDelay;
      return this;
    }

    Builder setReconnectMaxDelay(Duration reconnectMaxDelay) {
      this.reconnectMaxDelay = reconnectMaxDelay;
      return this;
    }

    Builder setInitialRetryBackoff(Duration initialRetryBackoff) {
      this.initialRetryBackoff = initialRetryBackoff;
      return this;
    }

    Builder setMaxRetryBackoff(Duration maxRetryBackoff) {
      this.maxRetryBackoff = maxRetryBackoff;
      return this;
    }

    boolean hasEndpoint() {
      return endpoint != null;
    }

    MqttSinkOptions build() {
      return new MqttSinkOptions(this);
    }
  }
}

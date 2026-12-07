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

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable description of a single PUBLISH.
 *
 * @author Haotian Zhang
 */
public final class PublishRequest {

  private final String topic;
  private final byte[] payload;
  private final int qos;
  private final boolean retained;
  private final Map<String, String> userProperties;

  public PublishRequest(
      String topic, byte[] payload, int qos, boolean retained, Map<String, String> userProperties) {
    this.topic = Objects.requireNonNull(topic, "topic");
    this.payload = Objects.requireNonNull(payload, "payload");
    this.qos = qos;
    this.retained = retained;
    // Callers must pass an immutable map: the only producer hands over the unmodifiable map owned
    // by the immutable MqttSinkOptions, and copying it here would allocate two collections per
    // PUBLISH on the hot path.
    this.userProperties = userProperties == null ? Collections.emptyMap() : userProperties;
  }

  public String getTopic() {
    return topic;
  }

  public byte[] getPayload() {
    return payload;
  }

  public int getQos() {
    return qos;
  }

  public boolean isRetained() {
    return retained;
  }

  public Map<String, String> getUserProperties() {
    return userProperties;
  }

  @Override
  public String toString() {
    return "PublishRequest{"
        + "topic="
        + topic
        + ", payloadLength="
        + payload.length
        + ", qos="
        + qos
        + ", retained="
        + retained
        + ", userPropertyKeys="
        + userProperties.keySet()
        + '}';
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof PublishRequest)) {
      return false;
    }
    PublishRequest that = (PublishRequest) o;
    return qos == that.qos
        && retained == that.retained
        && topic.equals(that.topic)
        && Arrays.equals(payload, that.payload)
        && userProperties.equals(that.userProperties);
  }

  @Override
  public int hashCode() {
    return 31 * Objects.hash(topic, qos, retained, userProperties) + Arrays.hashCode(payload);
  }
}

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

import com.hivemq.client.mqtt.exceptions.ConnectionClosedException;
import com.hivemq.client.mqtt.exceptions.ConnectionFailedException;
import com.hivemq.client.mqtt.exceptions.MqttClientStateException;
import com.hivemq.client.mqtt.exceptions.MqttDecodeException;
import com.hivemq.client.mqtt.exceptions.MqttEncodeException;
import com.hivemq.client.mqtt.exceptions.MqttSessionExpiredException;
import com.hivemq.client.mqtt.mqtt5.exceptions.Mqtt5DisconnectException;
import com.hivemq.client.mqtt.mqtt5.exceptions.Mqtt5PubAckException;
import com.hivemq.client.mqtt.mqtt5.exceptions.Mqtt5PubRecException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Decides whether a publish failure is worth retrying.
 *
 * <p>Connection loss, timeouts and transient server errors are retryable. Authentication and
 * malformed-message errors are not: retrying them only burns the retry budget before the same
 * failure surfaces again.
 *
 * @author Haotian Zhang
 */
public final class MqttFailureClassifier {

  private static final int NOT_AUTHORIZED = 0x87;
  private static final int TOPIC_NAME_INVALID = 0x90;
  private static final int PACKET_TOO_LARGE = 0x95;
  private static final int PAYLOAD_FORMAT_INVALID = 0x99;
  private static final int RETAIN_NOT_SUPPORTED = 0x9A;
  private static final int QOS_NOT_SUPPORTED = 0x9B;
  private static final int MALFORMED_PACKET = 0x81;
  private static final int PROTOCOL_ERROR = 0x82;

  private MqttFailureClassifier() {}

  public static boolean isRetryable(Throwable throwable) {
    if (throwable == null) {
      return false;
    }
    Throwable cause = unwrap(throwable);

    if (cause instanceof ConnectionClosedException
        || cause instanceof ConnectionFailedException
        || cause instanceof MqttClientStateException
        || cause instanceof MqttSessionExpiredException
        || cause instanceof TimeoutException) {
      return true;
    }
    if (cause instanceof MqttEncodeException || cause instanceof MqttDecodeException) {
      return false;
    }
    if (cause instanceof Mqtt5PubAckException) {
      return isRetryableReasonCode(
          ((Mqtt5PubAckException) cause).getMqttMessage().getReasonCode().getCode());
    }
    if (cause instanceof Mqtt5PubRecException) {
      return isRetryableReasonCode(
          ((Mqtt5PubRecException) cause).getMqttMessage().getReasonCode().getCode());
    }
    if (cause instanceof Mqtt5DisconnectException) {
      return isRetryableReasonCode(
          ((Mqtt5DisconnectException) cause).getMqttMessage().getReasonCode().getCode());
    }
    if (cause instanceof IllegalArgumentException) {
      return false;
    }
    // Unknown failures are treated as transient: the retry budget bounds the damage, and
    // failing a Flink task on an unrecognised network exception is worse than retrying.
    return true;
  }

  private static boolean isRetryableReasonCode(int code) {
    switch (code) {
      case NOT_AUTHORIZED:
      case TOPIC_NAME_INVALID:
      case PACKET_TOO_LARGE:
      case PAYLOAD_FORMAT_INVALID:
      case RETAIN_NOT_SUPPORTED:
      case QOS_NOT_SUPPORTED:
      case MALFORMED_PACKET:
      case PROTOCOL_ERROR:
        return false;
      default:
        return true;
    }
  }

  private static Throwable unwrap(Throwable throwable) {
    Throwable current = throwable;
    while ((current instanceof CompletionException || current instanceof ExecutionException)
        && current.getCause() != null) {
      current = current.getCause();
    }
    return current;
  }
}

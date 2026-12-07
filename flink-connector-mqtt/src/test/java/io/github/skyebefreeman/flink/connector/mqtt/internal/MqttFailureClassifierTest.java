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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

/**
 * Test for {@link MqttFailureClassifier}.
 *
 * @author Haotian Zhang
 */
class MqttFailureClassifierTest {

  @Test
  void nullIsNotRetryable() {
    assertThat(MqttFailureClassifier.isRetryable(null)).isFalse();
  }

  @Test
  void timeoutIsRetryable() {
    assertThat(MqttFailureClassifier.isRetryable(new TimeoutException("slow"))).isTrue();
  }

  @Test
  void unknownNetworkFailureIsTreatedAsTransient() {
    assertThat(MqttFailureClassifier.isRetryable(new IOException("reset"))).isTrue();
  }

  @Test
  void illegalArgumentIsNotRetryable() {
    assertThat(MqttFailureClassifier.isRetryable(new IllegalArgumentException("bad topic")))
        .isFalse();
  }

  @Test
  void unwrapsCompletionAndExecutionExceptions() {
    Throwable permanent = new IllegalArgumentException("bad topic");
    Throwable transientFailure = new TimeoutException("slow");

    assertThat(MqttFailureClassifier.isRetryable(new CompletionException(permanent))).isFalse();
    assertThat(MqttFailureClassifier.isRetryable(new ExecutionException(permanent))).isFalse();
    assertThat(
            MqttFailureClassifier.isRetryable(
                new CompletionException(new ExecutionException(transientFailure))))
        .isTrue();
  }
}

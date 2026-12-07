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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * Test for {@link ExponentialBackoff}.
 *
 * @author Haotian Zhang
 */
class ExponentialBackoffTest {

  private static final Duration INITIAL = Duration.ofMillis(100);
  private static final Duration MAX = Duration.ofSeconds(1);

  @Test
  void doublesPerAttemptUntilCap() {
    ExponentialBackoff backoff = new ExponentialBackoff(INITIAL, MAX, () -> 0.5);

    assertAround(backoff.delayMillis(1), 100);
    assertAround(backoff.delayMillis(2), 200);
    assertAround(backoff.delayMillis(3), 400);
    assertAround(backoff.delayMillis(4), 800);
    assertAround(backoff.delayMillis(5), 1000);
    assertAround(backoff.delayMillis(50), 1000);
  }

  @Test
  void nonPositiveAttemptUsesInitialDelay() {
    ExponentialBackoff backoff = new ExponentialBackoff(INITIAL, MAX, () -> 0.5);

    assertAround(backoff.delayMillis(0), 100);
    assertAround(backoff.delayMillis(-3), 100);
  }

  @Test
  void jitterStaysWithinTwentyPercent() {
    ExponentialBackoff low = new ExponentialBackoff(INITIAL, MAX, () -> 0.0);
    ExponentialBackoff high = new ExponentialBackoff(INITIAL, MAX, () -> 1.0);

    assertThat(low.delayMillis(1)).isBetween(79L, 80L);
    assertThat(high.delayMillis(1)).isBetween(119L, 121L);
  }

  @Test
  void jitterNeverExceedsMax() {
    ExponentialBackoff high = new ExponentialBackoff(INITIAL, MAX, () -> 1.0);

    assertThat(high.delayMillis(20)).isEqualTo(1000L);
  }

  @Test
  void outOfRangeRandomIsClamped() {
    ExponentialBackoff backoff = new ExponentialBackoff(INITIAL, MAX, () -> 7.0);

    assertThat(backoff.delayMillis(1)).isBetween(119L, 121L);
  }

  @Test
  void rejectsInvalidArguments() {
    assertThatThrownBy(() -> new ExponentialBackoff(Duration.ZERO, MAX))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ExponentialBackoff(Duration.ofMillis(-1), MAX))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ExponentialBackoff(MAX, INITIAL))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static void assertAround(long actual, long expected) {
    // The jitter multiplication is done in floating point and truncated, so allow 1ms.
    assertThat(actual).isBetween(expected - 1, expected);
  }
}

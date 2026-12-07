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

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;

/**
 * Exponential backoff with jitter for per-record retries.
 *
 * <p>Attempt 1 uses the initial delay; every further attempt doubles it up to the configured
 * maximum. A jitter factor in {@code [0.8, 1.2)} spreads retries of records that failed at the same
 * moment.
 *
 * @author Haotian Zhang
 */
public final class ExponentialBackoff {

  private final long initialMillis;
  private final long maxMillis;
  private final DoubleSupplier random;

  public ExponentialBackoff(Duration initial, Duration max) {
    this(initial, max, () -> ThreadLocalRandom.current().nextDouble());
  }

  ExponentialBackoff(Duration initial, Duration max, DoubleSupplier random) {
    if (initial.isNegative() || initial.isZero()) {
      throw new IllegalArgumentException("initial backoff must be positive: " + initial);
    }
    if (max.compareTo(initial) < 0) {
      throw new IllegalArgumentException("max backoff must not be smaller than initial");
    }
    this.initialMillis = initial.toMillis();
    this.maxMillis = max.toMillis();
    this.random = random;
  }

  /** Returns the delay in milliseconds for the given 1-based attempt number. */
  public long delayMillis(int attempt) {
    long base = initialMillis;
    for (int i = 1; i < attempt && base < maxMillis; i++) {
      base = base > maxMillis / 2 ? maxMillis : base * 2;
    }
    return jittered(base);
  }

  private long jittered(long base) {
    double factor = 0.8 + 0.4 * Math.max(0.0, Math.min(1.0, random.getAsDouble()));
    long delay = (long) (base * factor);
    return Math.max(1L, Math.min(maxMillis, delay));
  }
}

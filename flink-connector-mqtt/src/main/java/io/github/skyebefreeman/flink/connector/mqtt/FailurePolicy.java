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
import java.util.Objects;
import org.apache.flink.annotation.PublicEvolving;

/**
 * Decides what happens when a record cannot be published after the retries allowed for it.
 *
 * <p>Retryable failures are retried with exponential backoff until the per-record retry budget is
 * exhausted. Failures classified as non-retryable (for example authentication failures or an
 * invalid topic) skip retries and go straight to the terminal action.
 *
 * <p>Instances are immutable and serializable.
 *
 * @author Haotian Zhang
 */
@PublicEvolving
public final class FailurePolicy implements Serializable {

  private static final long serialVersionUID = 1L;

  /** Terminal action taken once a record can no longer be published. */
  public enum Type {
    /** Fail the task immediately. No retries are attempted. */
    FAIL,
    /** Retry within the budget, then drop the record and keep the task running. */
    RETRY_THEN_DROP,
    /** Retry within the budget, then fail the task. */
    RETRY_THEN_FAIL
  }

  private final Type type;
  private final Duration retryBudget;

  private FailurePolicy(Type type, Duration retryBudget) {
    this.type = Objects.requireNonNull(type, "type");
    this.retryBudget = retryBudget;
  }

  /** Fails the task on the first publish failure. No retries are attempted. */
  public static FailurePolicy fail() {
    return new FailurePolicy(Type.FAIL, Duration.ZERO);
  }

  /**
   * Retries a record for at most {@code retryBudget}, then drops it and keeps the task running.
   * Dropped records are counted and logged.
   */
  public static FailurePolicy retryThenDrop(Duration retryBudget) {
    return new FailurePolicy(Type.RETRY_THEN_DROP, requirePositive(retryBudget));
  }

  /** Retries a record for at most {@code retryBudget}, then fails the task. */
  public static FailurePolicy retryThenFail(Duration retryBudget) {
    return new FailurePolicy(Type.RETRY_THEN_FAIL, requirePositive(retryBudget));
  }

  private static Duration requirePositive(Duration budget) {
    Objects.requireNonNull(budget, "retryBudget");
    if (budget.isNegative() || budget.isZero()) {
      throw new IllegalArgumentException("retryBudget must be positive, but was " + budget);
    }
    return budget;
  }

  public Type getType() {
    return type;
  }

  /** Returns the per-record retry budget; {@link Duration#ZERO} when the policy fails fast. */
  public Duration getRetryBudget() {
    return retryBudget;
  }

  boolean allowsRetry() {
    return type != Type.FAIL;
  }

  boolean dropsOnExhaustion() {
    return type == Type.RETRY_THEN_DROP;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof FailurePolicy)) {
      return false;
    }
    FailurePolicy that = (FailurePolicy) o;
    return type == that.type && retryBudget.equals(that.retryBudget);
  }

  @Override
  public int hashCode() {
    return Objects.hash(type, retryBudget);
  }

  @Override
  public String toString() {
    return "FailurePolicy{" + type + ", retryBudget=" + retryBudget + '}';
  }
}

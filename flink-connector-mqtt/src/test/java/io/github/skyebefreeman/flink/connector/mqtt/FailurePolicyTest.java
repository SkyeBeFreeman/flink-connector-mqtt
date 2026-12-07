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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * Test for {@link FailurePolicy}.
 *
 * @author Haotian Zhang
 */
class FailurePolicyTest {

  @Test
  void failFailsFastWithoutRetries() {
    FailurePolicy policy = FailurePolicy.fail();

    assertThat(policy.getType()).isEqualTo(FailurePolicy.Type.FAIL);
    assertThat(policy.getRetryBudget()).isZero();
    assertThat(policy.allowsRetry()).isFalse();
    assertThat(policy.dropsOnExhaustion()).isFalse();
  }

  @Test
  void retryThenDropRetriesAndDrops() {
    FailurePolicy policy = FailurePolicy.retryThenDrop(Duration.ofSeconds(5));

    assertThat(policy.getType()).isEqualTo(FailurePolicy.Type.RETRY_THEN_DROP);
    assertThat(policy.getRetryBudget()).isEqualTo(Duration.ofSeconds(5));
    assertThat(policy.allowsRetry()).isTrue();
    assertThat(policy.dropsOnExhaustion()).isTrue();
  }

  @Test
  void retryThenFailRetriesAndFails() {
    FailurePolicy policy = FailurePolicy.retryThenFail(Duration.ofSeconds(5));

    assertThat(policy.getType()).isEqualTo(FailurePolicy.Type.RETRY_THEN_FAIL);
    assertThat(policy.getRetryBudget()).isEqualTo(Duration.ofSeconds(5));
    assertThat(policy.allowsRetry()).isTrue();
    assertThat(policy.dropsOnExhaustion()).isFalse();
  }

  @Test
  void rejectsNonPositiveRetryBudget() {
    assertThatThrownBy(() -> FailurePolicy.retryThenDrop(Duration.ZERO))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("retryBudget");
    assertThatThrownBy(() -> FailurePolicy.retryThenFail(Duration.ofMillis(-1)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("retryBudget");
    assertThatThrownBy(() -> FailurePolicy.retryThenDrop(null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void implementsValueEquality() {
    assertThat(FailurePolicy.retryThenFail(Duration.ofSeconds(3)))
        .isEqualTo(FailurePolicy.retryThenFail(Duration.ofSeconds(3)))
        .hasSameHashCodeAs(FailurePolicy.retryThenFail(Duration.ofSeconds(3)))
        .isNotEqualTo(FailurePolicy.retryThenFail(Duration.ofSeconds(4)))
        .isNotEqualTo(FailurePolicy.retryThenDrop(Duration.ofSeconds(3)));
  }
}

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

import org.junit.jupiter.api.Test;

/**
 * Test for {@link Qos}.
 *
 * @author Haotian Zhang
 */
class QosTest {

  @Test
  void mapsEnumToWireLevel() {
    assertThat(Qos.AT_MOST_ONCE.level()).isZero();
    assertThat(Qos.AT_LEAST_ONCE.level()).isEqualTo(1);
    assertThat(Qos.EXACTLY_ONCE.level()).isEqualTo(2);
  }
}

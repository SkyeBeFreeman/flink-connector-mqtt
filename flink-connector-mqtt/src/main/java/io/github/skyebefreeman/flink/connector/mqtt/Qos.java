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

import org.apache.flink.annotation.PublicEvolving;

/**
 * MQTT quality of service levels, mapped to their wire-level codes.
 *
 * @author Haotian Zhang
 */
@PublicEvolving
public enum Qos {
  AT_MOST_ONCE(0),
  AT_LEAST_ONCE(1),
  EXACTLY_ONCE(2);

  private final int level;

  Qos(int level) {
    this.level = level;
  }

  /** Returns the numeric QoS level defined by the MQTT specification. */
  public int level() {
    return level;
  }
}

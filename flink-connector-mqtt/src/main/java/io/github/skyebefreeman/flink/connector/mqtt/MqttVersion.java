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
 * MQTT protocol version used by the sink.
 *
 * @author Haotian Zhang
 */
@PublicEvolving
public enum MqttVersion {
  /** MQTT 3.1.1. User properties are not available with this version. */
  MQTT_3_1_1,
  /** MQTT 5.0. */
  MQTT_5
}

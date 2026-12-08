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
import java.util.Map;
import org.apache.flink.annotation.PublicEvolving;

/**
 * Chooses the MQTT 5 user properties for every record.
 *
 * <p>Some systems carry message identity in user properties (for example a {@code $__messageId}
 * used by session-state tracking), so the properties have to differ per record and cannot be a sink
 * level setting. The selector is evaluated once per record; returning {@code null} means the record
 * carries no user properties and is not an error. Keys and values must not be {@code null}: the
 * MQTT 5 wire format has no null string, so a null entry fails the record with an {@link
 * java.io.IOException} instead of being dropped silently.
 *
 * <p>Requires {@link MqttVersion#MQTT_5}; setting it on MQTT 3.1.1 fails at build time.
 *
 * @param <T> type of the records written to the sink
 * @author Haotian Zhang
 */
@PublicEvolving
@FunctionalInterface
public interface UserPropertiesSelector<T> extends Serializable {

  /**
   * Returns the user properties for the given record.
   *
   * @param element the record to attach properties to
   * @return the properties to publish, or {@code null} for none; neither keys nor values may be
   *     {@code null}
   * @throws Exception if the properties cannot be determined; the sink fails the write
   */
  Map<String, String> selectUserProperties(T element) throws Exception;
}

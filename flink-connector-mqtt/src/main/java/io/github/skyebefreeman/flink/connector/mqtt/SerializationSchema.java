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
import org.apache.flink.annotation.PublicEvolving;

/**
 * Converts a record into the payload published to the broker.
 *
 * @param <T> type of the records written to the sink
 * @author Haotian Zhang
 */
@PublicEvolving
@FunctionalInterface
public interface SerializationSchema<T> extends Serializable {

  /**
   * Serializes the record into MQTT payload bytes.
   *
   * @param element the record to serialize
   * @return the payload; must not be {@code null}
   * @throws Exception if serialization fails; the sink fails the write
   */
  byte[] serialize(T element) throws Exception;
}

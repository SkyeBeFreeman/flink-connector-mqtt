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
 * Chooses the MQTT topic for every record.
 *
 * <p>The topic is evaluated per record, so a single sink can route different records to different
 * topics. The returned topic must be a valid publish topic: it may not be empty and may not contain
 * the MQTT wildcard characters {@code +} or {@code #}.
 *
 * @param <T> type of the records written to the sink
 * @author Haotian Zhang
 */
@PublicEvolving
@FunctionalInterface
public interface TopicSelector<T> extends Serializable {

  /**
   * Returns the topic for the given record.
   *
   * @param element the record to route
   * @return a non-empty topic without wildcard characters
   * @throws Exception if the topic cannot be determined; the sink fails the write
   */
  String selectTopic(T element) throws Exception;
}

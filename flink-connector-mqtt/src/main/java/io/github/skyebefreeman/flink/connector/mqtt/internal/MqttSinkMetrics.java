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

import java.util.function.IntSupplier;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;

/**
 * Flink metrics exposed by every sink writer.
 *
 * <p>Counters are created eagerly so they show up as soon as the writer is instantiated; gauges are
 * registered once the writer state they read is available.
 *
 * @author Haotian Zhang
 */
public final class MqttSinkMetrics {

  public final Counter sent;
  public final Counter failed;
  public final Counter retried;
  public final Counter dropped;
  public final Counter flushTimeout;
  public final Counter reconnect;

  private final MetricGroup group;

  public MqttSinkMetrics(MetricGroup group) {
    this.group = group;
    this.sent = group.counter("sent");
    this.failed = group.counter("failed");
    this.retried = group.counter("retried");
    this.dropped = group.counter("dropped");
    this.flushTimeout = group.counter("flushTimeout");
    this.reconnect = group.counter("reconnect");
  }

  public void registerGauges(IntSupplier inFlight, IntSupplier pending) {
    group.gauge("inflight", (Gauge<Integer>) inFlight::getAsInt);
    group.gauge("pending", (Gauge<Integer>) pending::getAsInt);
  }
}

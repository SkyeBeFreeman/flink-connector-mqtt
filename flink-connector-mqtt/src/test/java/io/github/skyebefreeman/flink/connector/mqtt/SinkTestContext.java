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

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;

/**
 * Builds the mocked {@link Sink.InitContext} shared by the end-to-end tests.
 *
 * @author Haotian Zhang
 */
final class SinkTestContext {

  private SinkTestContext() {}

  static Sink.InitContext create() {
    SinkWriterMetricGroup metricGroup = mock(SinkWriterMetricGroup.class);
    doAnswer(invocation -> new SimpleCounter()).when(metricGroup).counter(anyString());

    Sink.InitContext context = mock(Sink.InitContext.class);
    when(context.metricGroup()).thenReturn(metricGroup);
    when(context.getSubtaskId()).thenReturn(0);
    return context;
  }
}

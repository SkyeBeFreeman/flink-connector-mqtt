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

import org.junit.jupiter.api.Test;

/**
 * Test for {@link Endpoint}.
 *
 * @author Haotian Zhang
 */
class EndpointTest {

  @Test
  void parsesTcpWithPort() {
    Endpoint endpoint = Endpoint.parse("tcp://broker.example.com:11883");

    assertThat(endpoint.getHost()).isEqualTo("broker.example.com");
    assertThat(endpoint.getPort()).isEqualTo(11883);
    assertThat(endpoint.isTls()).isFalse();
  }

  @Test
  void usesDefaultPortPerScheme() {
    assertThat(Endpoint.parse("tcp://broker").getPort()).isEqualTo(1883);
    assertThat(Endpoint.parse("broker").getPort()).isEqualTo(1883);
    assertThat(Endpoint.parse("ssl://broker").getPort()).isEqualTo(8883);
    assertThat(Endpoint.parse("ssl://broker").isTls()).isTrue();
  }

  @Test
  void parsesBareHostAndPort() {
    Endpoint endpoint = Endpoint.parse("10.0.0.5:2883");

    assertThat(endpoint.getHost()).isEqualTo("10.0.0.5");
    assertThat(endpoint.getPort()).isEqualTo(2883);
    assertThat(endpoint.isTls()).isFalse();
  }

  @Test
  void parsesBracketedIpv6() {
    Endpoint endpoint = Endpoint.parse("tcp://[::1]:1884");

    assertThat(endpoint.getHost()).isEqualTo("::1");
    assertThat(endpoint.getPort()).isEqualTo(1884);
    assertThat(Endpoint.parse("ssl://[2001:db8::1]").getPort()).isEqualTo(8883);
  }

  @Test
  void roundTripsBracketedIpv6Hosts() {
    Endpoint parsed = Endpoint.parse("ssl://[2001:db8::1]:8884");

    assertThat(parsed.getPort()).isEqualTo(8884);
    Endpoint reparsed = Endpoint.parse(parsed.toString());
    assertThat(reparsed.getHost()).isEqualTo("2001:db8::1");
    assertThat(reparsed.getPort()).isEqualTo(8884);
    assertThat(reparsed.isTls()).isTrue();
  }

  @Test
  void rejectsUnbracketedIpv6Authorities() {
    assertThatThrownBy(() -> Endpoint.parse("tcp://2001:db8::1:1883"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("brackets");
  }

  @Test
  void schemeIsCaseInsensitiveAndTrimmed() {
    Endpoint endpoint = Endpoint.parse("  SSL://broker:9000  ");

    assertThat(endpoint.isTls()).isTrue();
    assertThat(endpoint.getPort()).isEqualTo(9000);
  }

  @Test
  void rejectsMalformedEndpoints() {
    assertThatThrownBy(() -> Endpoint.parse("")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Endpoint.parse("tcp://")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Endpoint.parse("http://broker:1883"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("http");
    assertThatThrownBy(() -> Endpoint.parse("tcp://broker:abc"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Endpoint.parse("tcp://broker:0"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Endpoint.parse("tcp://broker:65536"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Endpoint.parse("tcp://[::1"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Endpoint.parse("tcp://:1883"))
        .isInstanceOf(IllegalArgumentException.class);
  }
}

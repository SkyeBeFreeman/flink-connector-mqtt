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
import java.util.Locale;
import java.util.Objects;

/**
 * Parsed broker address.
 *
 * @author Haotian Zhang
 */
final class Endpoint implements Serializable {

  private static final long serialVersionUID = 1L;

  private static final int DEFAULT_PLAIN_PORT = 1883;
  private static final int DEFAULT_TLS_PORT = 8883;

  private final String host;
  private final int port;
  private final boolean tls;

  private Endpoint(String host, int port, boolean tls) {
    this.host = host;
    this.port = port;
    this.tls = tls;
  }

  String getHost() {
    return host;
  }

  int getPort() {
    return port;
  }

  boolean isTls() {
    return tls;
  }

  /**
   * Accepts {@code tcp://host:port}, {@code ssl://host:port} and the bare {@code host:port} form
   * (plain TCP). IPv6 literals must be bracketed, e.g. {@code tcp://[::1]:1883}.
   */
  static Endpoint parse(String endpoint) {
    Objects.requireNonNull(endpoint, "endpoint");
    String value = endpoint.trim();
    if (value.isEmpty()) {
      throw new IllegalArgumentException("endpoint must not be empty");
    }

    String scheme = "tcp";
    String authority = value;
    int schemeSeparator = value.indexOf("://");
    if (schemeSeparator >= 0) {
      scheme = value.substring(0, schemeSeparator).toLowerCase(Locale.ROOT);
      authority = value.substring(schemeSeparator + 3);
    }

    boolean tls;
    switch (scheme) {
      case "tcp":
      case "mqtt":
        tls = false;
        break;
      case "ssl":
      case "tls":
      case "mqtts":
        tls = true;
        break;
      default:
        throw new IllegalArgumentException(
            "Unsupported endpoint scheme '" + scheme + "'. Use tcp://, ssl:// or host:port.");
    }

    if (authority.isEmpty()) {
      throw new IllegalArgumentException("endpoint is missing a host: " + endpoint);
    }

    String host;
    String portPart = null;
    if (authority.startsWith("[")) {
      int closingBracket = authority.indexOf(']');
      if (closingBracket < 0) {
        throw new IllegalArgumentException("Unbalanced '[' in endpoint: " + endpoint);
      }
      host = authority.substring(1, closingBracket);
      String remainder = authority.substring(closingBracket + 1);
      if (!remainder.isEmpty()) {
        if (!remainder.startsWith(":")) {
          throw new IllegalArgumentException("Invalid endpoint: " + endpoint);
        }
        portPart = remainder.substring(1);
      }
    } else {
      int colon = authority.lastIndexOf(':');
      if (colon >= 0) {
        host = authority.substring(0, colon);
        if (host.indexOf(':') >= 0) {
          throw new IllegalArgumentException(
              "IPv6 hosts must be written in brackets, for example tcp://[::1]:1883: " + endpoint);
        }
        portPart = authority.substring(colon + 1);
      } else {
        host = authority;
      }
    }

    if (host.isEmpty()) {
      throw new IllegalArgumentException("endpoint is missing a host: " + endpoint);
    }

    int port = tls ? DEFAULT_TLS_PORT : DEFAULT_PLAIN_PORT;
    if (portPart != null && !portPart.isEmpty()) {
      try {
        port = Integer.parseInt(portPart);
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException("Invalid port in endpoint: " + endpoint, e);
      }
      if (port < 1 || port > 65535) {
        throw new IllegalArgumentException("Port out of range in endpoint: " + endpoint);
      }
    }

    return new Endpoint(host, port, tls);
  }

  @Override
  public String toString() {
    // Brackets are required for IPv6 so the result parses back into the same host and port.
    String printedHost = host.indexOf(':') >= 0 ? "[" + host + "]" : host;
    return (tls ? "ssl://" : "tcp://") + printedHost + ":" + port;
  }
}

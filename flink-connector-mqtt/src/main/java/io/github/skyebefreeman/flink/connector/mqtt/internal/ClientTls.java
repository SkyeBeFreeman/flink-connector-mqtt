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

import com.hivemq.client.mqtt.MqttClientBuilderBase;
import com.hivemq.client.mqtt.MqttClientSslConfigBuilder;
import io.github.skyebefreeman.flink.connector.mqtt.TlsConfig;
import java.io.IOException;
import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.TrustManagerFactory;

/**
 * Applies {@link TlsConfig} to a HiveMQ client builder.
 *
 * @author Haotian Zhang
 */
final class ClientTls {

  private ClientTls() {}

  static <B extends MqttClientBuilderBase<B>> B configure(B builder, TlsConfig tls)
      throws IOException {
    if (tls == null) {
      return builder.sslWithDefaultConfig();
    }

    KeyManagerFactory keyManagers = tls.createKeyManagerFactory();
    TrustManagerFactory trustManagers = tls.createTrustManagerFactory();

    MqttClientSslConfigBuilder.Nested<? extends B> ssl = builder.sslConfig();
    if (keyManagers != null) {
      ssl.keyManagerFactory(keyManagers);
    }
    if (trustManagers != null) {
      ssl.trustManagerFactory(trustManagers);
    }
    if (!tls.isHostnameVerification()) {
      HostnameVerifier acceptAll = (hostname, session) -> true;
      ssl.hostnameVerifier(acceptAll);
    }
    return ssl.applySslConfig();
  }
}

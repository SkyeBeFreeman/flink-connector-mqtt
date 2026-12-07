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

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.Objects;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.TrustManagerFactory;
import org.apache.flink.annotation.PublicEvolving;

/**
 * TLS material for an {@code ssl://} endpoint.
 *
 * <p>Paths point at keystore files on every machine that runs the job, so a connector configured
 * with TLS is not portable across workers unless the files are deployed alongside it. When no TLS
 * configuration is provided the JVM default trust material is used.
 *
 * @author Haotian Zhang
 */
@PublicEvolving
public final class TlsConfig implements Serializable {

  private static final long serialVersionUID = 1L;

  private final String trustStorePath;
  private final String trustStorePassword;
  private final String trustStoreType;
  private final String keyStorePath;
  private final String keyStorePassword;
  private final String keyStoreType;
  private final boolean hostnameVerification;

  private TlsConfig(Builder builder) {
    this.trustStorePath = builder.trustStorePath;
    this.trustStorePassword = builder.trustStorePassword;
    this.trustStoreType = builder.trustStoreType;
    this.keyStorePath = builder.keyStorePath;
    this.keyStorePassword = builder.keyStorePassword;
    this.keyStoreType = builder.keyStoreType;
    this.hostnameVerification = builder.hostnameVerification;
  }

  public static Builder builder() {
    return new Builder();
  }

  public String getTrustStorePath() {
    return trustStorePath;
  }

  public String getKeyStorePath() {
    return keyStorePath;
  }

  public boolean isHostnameVerification() {
    return hostnameVerification;
  }

  /** Returns a key manager factory, or {@code null} when no client keystore is configured. */
  public KeyManagerFactory createKeyManagerFactory() throws IOException {
    if (keyStorePath == null) {
      return null;
    }
    try {
      KeyStore keyStore = loadKeyStore(keyStorePath, keyStorePassword, keyStoreType);
      KeyManagerFactory keyManagers =
          KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
      keyManagers.init(
          keyStore, keyStorePassword == null ? new char[0] : keyStorePassword.toCharArray());
      return keyManagers;
    } catch (GeneralSecurityException e) {
      throw new IOException("Failed to initialize client keystore", e);
    }
  }

  /** Returns a trust manager factory, or {@code null} when the JVM default trust store is used. */
  public TrustManagerFactory createTrustManagerFactory() throws IOException {
    if (trustStorePath == null) {
      return null;
    }
    try {
      KeyStore trustStore = loadKeyStore(trustStorePath, trustStorePassword, trustStoreType);
      TrustManagerFactory trustManagers =
          TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
      trustManagers.init(trustStore);
      return trustManagers;
    } catch (GeneralSecurityException e) {
      throw new IOException("Failed to initialize trust store", e);
    }
  }

  private static KeyStore loadKeyStore(String path, String password, String type)
      throws GeneralSecurityException, IOException {
    Path file = Paths.get(path);
    if (!Files.isReadable(file)) {
      throw new IOException("Keystore is not readable: " + file);
    }
    KeyStore keyStore = KeyStore.getInstance(type);
    try (InputStream in = Files.newInputStream(file)) {
      keyStore.load(in, password == null ? new char[0] : password.toCharArray());
    }
    return keyStore;
  }

  @Override
  public String toString() {
    return "TlsConfig{"
        + "trustStorePath="
        + trustStorePath
        + ", trustStoreType="
        + trustStoreType
        + ", keyStorePath="
        + keyStorePath
        + ", keyStoreType="
        + keyStoreType
        + ", hostnameVerification="
        + hostnameVerification
        + ", trustStorePassword=***, keyStorePassword=***}";
  }

  /** Builder for {@link TlsConfig}. */
  public static final class Builder {

    private String trustStorePath;
    private String trustStorePassword;
    private String trustStoreType = "JKS";
    private String keyStorePath;
    private String keyStorePassword;
    private String keyStoreType = "JKS";
    private boolean hostnameVerification = true;

    private Builder() {}

    public Builder trustStore(String path, String password, String type) {
      this.trustStorePath = Objects.requireNonNull(path, "trustStorePath");
      this.trustStorePassword = password;
      this.trustStoreType = Objects.requireNonNull(type, "trustStoreType");
      return this;
    }

    public Builder trustStore(String path, String password) {
      return trustStore(path, password, "JKS");
    }

    public Builder keyStore(String path, String password, String type) {
      this.keyStorePath = Objects.requireNonNull(path, "keyStorePath");
      this.keyStorePassword = password;
      this.keyStoreType = Objects.requireNonNull(type, "keyStoreType");
      return this;
    }

    public Builder keyStore(String path, String password) {
      return keyStore(path, password, "JKS");
    }

    public Builder hostnameVerification(boolean enabled) {
      this.hostnameVerification = enabled;
      return this;
    }

    public TlsConfig build() {
      return new TlsConfig(this);
    }
  }
}

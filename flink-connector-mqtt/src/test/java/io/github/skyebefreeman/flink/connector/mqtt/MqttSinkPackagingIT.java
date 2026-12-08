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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import org.junit.jupiter.api.Test;

/**
 * Guards the layout of the published jar.
 *
 * <p>The connector ships as a self-contained jar: users drop it into {@code lib/} next to Flink and
 * other connectors, so every bundled dependency must be relocated. An unrelocated package would
 * shadow whatever version the cluster already has on its classpath (Netty being the usual victim).
 *
 * <p>Failsafe runs this in the integration-test phase, after the jar has been assembled.
 *
 * @author Haotian Zhang
 */
class MqttSinkPackagingIT {

  private static final String OWN_CLASS =
      "io/github/skyebefreeman/flink/connector/mqtt/MqttSink.class";

  private static final String SHADED_PREFIX =
      "io/github/skyebefreeman/flink/connector/mqtt/shaded/";

  /**
   * Top-level packages owned by the runtime dependencies. A new dependency that is added without a
   * relocation shows up here as a failed assertion instead of as a classpath conflict in
   * production.
   */
  private static final List<String> THIRD_PARTY_ROOTS =
      Arrays.asList(
          "com/hivemq/",
          "io/netty/",
          "io/reactivex/",
          "org/reactivestreams/",
          "org/jctools/",
          "org/jetbrains/annotations/",
          "org/intellij/lang/annotations/",
          "dagger/",
          "javax/inject/");

  @Test
  void bundlesEveryDependencyUnderTheRelocatedPrefix() throws IOException {
    Path jar = jarPath();
    List<String> entries = entryNames(jar);

    assertThat(entries).contains(OWN_CLASS);
    assertThat(entries).anyMatch(name -> name.startsWith(SHADED_PREFIX));

    List<String> unrelocated = new ArrayList<>();
    for (String name : entries) {
      for (String root : THIRD_PARTY_ROOTS) {
        if (name.startsWith(root)) {
          unrelocated.add(name);
        }
      }
    }
    assertThat(unrelocated)
        .as("packages of bundled dependencies must be relocated under %s", SHADED_PREFIX)
        .isEmpty();
  }

  @Test
  void carriesNoSignatureFilesAndKeepsTheModuleName() throws IOException {
    Path jar = jarPath();
    List<String> entries = entryNames(jar);

    assertThat(entries)
        .noneMatch(
            name ->
                name.startsWith("META-INF/")
                    && (name.endsWith(".SF") || name.endsWith(".DSA") || name.endsWith(".RSA")));

    try (JarFile file = new JarFile(jar.toFile())) {
      assertThat(file.getManifest().getMainAttributes().getValue("Automatic-Module-Name"))
          .isEqualTo("io.github.skyebefreeman.flink.connector.mqtt");
    }
  }

  private static List<String> entryNames(Path jar) throws IOException {
    List<String> names = new ArrayList<>();
    try (JarFile file = new JarFile(jar.toFile())) {
      for (JarEntry entry : java.util.Collections.list(file.entries())) {
        names.add(entry.getName());
      }
    }
    return names;
  }

  private static Path jarPath() {
    String configured = System.getProperty("mqttSinkJar");
    assertThat(configured)
        .as("mqttSinkJar is set by the failsafe configuration; run the build via Maven")
        .isNotNull();
    Path jar = Paths.get(configured);
    assertThat(Files.isRegularFile(jar)).as("the packaged jar exists at %s", jar).isTrue();
    return jar;
  }
}

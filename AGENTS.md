# AGENTS.md

This file is the project-level AI collaboration guide for this repository. When it conflicts with
the user-level `~/.agents/AGENTS.md`, the user-level rules take precedence.

## Project scope

An MQTT Sink connector on the Flink DataStream platform (Apache-2.0). Design goals:

- The topic is selected per record (`TopicSelector`), so one sink can fan out to any topic hierarchy.
- At-least-once: flush on checkpoint, replay after recovery.
- Bounded in-flight window (`maxInFlight`) and pending queue (`maxPending`), so a slow broker cannot
  grow memory without bound.
- Configurable failure handling: `fail` / `retryThenDrop` / `retryThenFail`, with the retry budget
  tracked per record.
- Optional key-ordered publishing (`KeySelector`) that keeps records with the same key in order.

## Module layout

```
flink-connector-mqtt-parent          parent POM: dependency versions, plugins, release setup
└── flink-connector-mqtt             the connector itself (the only module producing a jar)
```

The module produces one self-contained jar. `maven-shade-plugin` bundles every runtime dependency
(HiveMQ client, Netty, RxJava, Reactive Streams, JCTools, Dagger, javax.inject and the JetBrains
annotations) and relocates it under
`io.github.skyebefreeman.flink.connector.mqtt.shaded`. That is what lets the jar sit in `lib/`
next to Flink and other connectors without shadowing their Netty or RxJava. Flink and SLF4J stay
`provided`; test-only dependencies are never shaded.

**Adding a runtime dependency means adding a relocation for its packages in
`flink-connector-mqtt/pom.xml`.** `MqttSinkPackagingIT` fails when a bundled package escapes the
relocated prefix, so a forgotten relocation surfaces in CI rather than as a classpath conflict on a
user's cluster. Do not enable `minimizeJar`: the client resolves Dagger-generated factories and
Netty internals reflectively.

Packages inside `flink-connector-mqtt`:

- `io.github.skyebefreeman.flink.connector.mqtt`: public API (`MqttSink`, `MqttSinkBuilder`,
  `MqttSinkOptions`, `FailurePolicy`, `Qos`, `MqttVersion`, `OverflowStrategy`, `TlsConfig`,
  `TopicSelector`, `SerializationSchema`, `UserPropertiesSelector`). The package also holds
  `MqttSinkWriter` (public, but its constructor is package-private; users must not instantiate it
  directly), the package-private `Endpoint`, and `MqttSinkOptions.Builder`.
- `.internal`: implementation details with no compatibility promise (client facade, failure
  classification, backoff, metrics, TLS loading). **Never expose `.internal` types in public API
  signatures.**

If a Table API / SQL connector is needed later, add a new `flink-connector-mqtt-table` submodule
instead of stuffing it into the existing module.

## Versions and branches

The version follows the Kafka connector convention: `<connector version>-<target Flink version>`,
for example `0.1.0-1.20`.

- Current line: `main` targets Flink 1.20, `flink.version=1.20.4`.
- To support a new Flink line, cut a `v<connector-minor>` branch from `main` to maintain the old
  line, and upgrade the Flink version on `main`. Never build multiple Flink versions from one branch.
- SNAPSHOT development version: `0.1.0-1.20-SNAPSHOT`.

## Build and test

Requires JDK 11 + Maven 3.8.6+; both production and test code compile to Java 11 bytecode
(`maven.compiler.release=11`, `testRelease=11`). This matches the Flink 1.20 runtime requirement:
Flink dropped Java 8 in 1.18. CI runs `mvn verify` once on JDK 11 and once on JDK 17, the two JDKs
Flink 1.20 supports; Java 21 is only supported from Flink 2.0, so do not add it to the matrix.

```bash
mvn spotless:apply                 # format after changing code
mvn verify                         # spotless check + unit tests + integration tests
mvn -pl flink-connector-mqtt -Dit.test=MqttSinkMoquetteIT verify   # only the embedded-broker IT
```

Test layers:

- Unit tests (Surefire, `*Test`): no network. `MqttSinkWriterTest` uses a `FakeClient` to control
  acknowledgements and failures, covering the in-flight window, retries, drops, per-key ordering,
  flush timeouts and overflow strategies.
- Integration tests (Failsafe, `*IT`): `MqttSinkMoquetteIT` uses embedded Moquette and covers
  end-to-end publishing, multiple topics, per-key ordering and recovery after a broker restart;
  `MqttSinkEmqxMqtt5IT` starts EMQX with Testcontainers and covers MQTT 5 and user properties, and
  is skipped automatically when Docker is unavailable
  (`@Testcontainers(disabledWithoutDocker = true)`). `MqttSinkPackagingIT` inspects the assembled
  jar and fails if a bundled dependency was not relocated.

Whenever you change the `MqttSinkWriter` state machine (especially retries and per-key queues), add
unit tests at the same time. Integration tests alone are not enough: such bugs depend on exact
timing.

## Code style

- Formatting: Spotless + google-java-format (GOOGLE style, 2-space indent, 100 columns). Run
  `mvn spotless:apply` before committing.
- Every new file must carry the Apache-2.0 license header (defined in `.licenserc.yaml` and checked
  in CI by `apache/skywalking-eyes`; `mvn verify` no longer checks it).
- Code comments, Javadoc, log messages and exception messages are always English. Documentation is
  English by default (`README.md`), with a Chinese translation (`README-zh.md`); design docs keep an
  English and a Chinese copy.
- Comments only explain WHY (hidden constraints, invariants, easy-to-get-wrong parts), not WHAT the
  code does.
- Public API is annotated with `@PublicEvolving`; the `.internal` package is not.
- Every class ends its class-level Javadoc with an `@author` tag, after other block tags (`@param`,
  `@return`). The name is the person who wrote the class, so do not hard-code a fixed value. This
  applies to all classes, including `.internal` and tests.
- A unit test class documents what it covers as `Test for {@link <class under test>}.`

## Key invariants (read before changing code)

1. `pendingCount` tracks every record accepted but not finished (including retries); `inFlight` only
   counts PUBLISHes actually waiting for broker acknowledgement. Both must decrease monotonically;
   neither may leak.
2. A keyed record **keeps** its `busyKeys` slot during retry backoff; once backoff ends the record is
   put back at the head of its lane and dispatched again. Violating this reorders records with the
   same key (or wedges that key forever).
3. A `flush()` timeout during job execution is not an error: records are replayed after recovery, so
   count `flushTimeout` and return normally. With `endOfInput=true` there is no recovery path, so a
   timeout must throw `IOException` and fail the job instead of silently dropping data. A fatal
   error that has already occurred always fails the flush.
4. Non-retryable failures (authentication, invalid topic, oversized message, ...) go straight to the
   terminal action and do not consume retry budget.
5. Passwords and key passwords must never appear in `toString()`, logs or exception messages;
   `MqttSinkOptions`/`TlsConfig` `toString()` must stay redacted.
6. Records only reach the client after `TopicSelector`, `SerializationSchema` and
   `UserPropertiesSelector` output has been validated. A null topic, payload, user-property key or
   value fails the record with a descriptive `IOException` at `write()` time; it must never be
   passed through for the client to reject with an unrelated encoder error.

## Commit conventions

- Conventional Commits in English: `<type>: <subject>`, commonly `feat` / `fix` / `refactor` /
  `test` / `docs` / `chore`.
- Code changes must pass `mvn verify` first; documentation-only changes may skip it.
- Every commit carries a `Signed-off-by` line (`git commit -s`), i.e. DCO.
- Commits produced with AI assistance add the matching `Co-Authored-By` trailer at the end of the
  message body.

## Release

Maven Central publishing is not enabled yet (the `release` profile is ready). Before publishing:
create a GPG key, get a Sonatype Central account, complete the `developers`/`scm` information in
`pom.xml`, and drop the `-SNAPSHOT` suffix.

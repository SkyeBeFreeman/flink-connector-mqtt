# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

The version scheme is `<connector version>-<Flink minor>`, so `0.1.0-1.20` is the first connector
release targeting Flink 1.20.

## [Unreleased]

## [0.1.0-1.20] - first release

### Added

- `MqttSink` / `MqttSinkBuilder` DataStream sink with per-record `TopicSelector`.
- At-least-once delivery: `flush` on checkpoint with a configurable timeout, replay from checkpoint
  on recovery.
- Bounded in-flight window (`maxInFlight`) and pending queue (`maxPending`) with `BLOCK` and `DROP`
  overflow strategies.
- Failure policies `fail`, `retryThenDrop` and `retryThenFail`, with a per-record retry budget,
  exponential backoff with jitter and retryable/non-retryable classification.
- Optional per-key single-flight ordering through `KeySelector`.
- MQTT 3.1.1 and MQTT 5.0 support, including MQTT 5 user properties and reason-code aware failure
  classification.
- Per-record MQTT 5 user properties through `UserPropertiesSelector`, for properties that must
  differ per message such as a unique `$__messageId`.
- `setReconnectInitialDelay` and `setReconnectMaxDelay` to tune the client's automatic reconnect
  backoff.
- The published jar is self-contained: the HiveMQ client, Netty, RxJava and the remaining runtime
  dependencies are bundled and relocated under `io.github.skyebefreeman.flink.connector.mqtt.shaded`,
  so the jar can be dropped into `lib/` without shadowing the cluster's own libraries.
- A `UserPropertiesSelector` result with a null key or value fails the record with an `IOException`
  instead of surfacing as an encoder error.
- Username/password authentication and TLS via JKS/PKCS12 trust and key stores.
- Metrics: `sent`, `failed`, `retried`, `dropped`, `inflight`, `pending`, `flushTimeout`,
  `reconnect`.
- Unit tests, embedded Moquette integration tests and a Testcontainers EMQX MQTT 5 test.

[Unreleased]: https://github.com/SkyeBeFreeman/flink-connector-mqtt/compare/v0.1.0-1.20...HEAD
[0.1.0-1.20]: https://github.com/SkyeBeFreeman/flink-connector-mqtt/releases/tag/v0.1.0-1.20

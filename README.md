# Apache Flink MQTT Connector

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Flink](https://img.shields.io/badge/Flink-1.20.x-orange.svg)](https://flink.apache.org)
[![MQTT](https://img.shields.io/badge/MQTT-3.1.1%20%7C%205.0-brightgreen.svg)](https://mqtt.org)

English | [简体中文](README-zh.md)

A [DataStream](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/overview/)
sink that publishes records to an MQTT broker, with the topic chosen per record.

Apache Flink ships connectors for Kafka, Pulsar, Elasticsearch and many other systems, but has no
MQTT connector. This project fills that gap with a small, dependency-light sink built on the
[HiveMQ MQTT client](https://github.com/hivemq/hivemq-mqtt-client).

## Features

- **Per-record topic selection.** The topic is computed from each record by a `TopicSelector`, so a
  single sink can fan out to arbitrary topic hierarchies (for example one topic per device).
- **At-least-once delivery.** Records are flushed when a checkpoint is triggered; on recovery the
  job replays everything from the last checkpoint.
- **Bounded in-flight window.** A configurable number of PUBLISH calls may be outstanding at once,
  which bounds memory and broker load without serialising the whole stream.
- **Configurable failure handling.** Fail fast, retry then drop, or retry then fail, with a
  per-record retry budget and exponential backoff with jitter.
- **Optional per-key ordering.** With a `KeySelector`, records sharing a key are published strictly
  one at a time, in the order Flink delivers them.
- **MQTT 5.0 and 3.1.1.** Choose the protocol version; MQTT 5 adds user properties and reason-code
  aware failure classification.
- **TLS and authentication.** Username/password plus JKS or PKCS12 trust/key material.
- **Metrics.** Sent, failed, retried, dropped, in-flight, pending, flush timeouts and reconnects.

## Compatibility

| Connector version | Flink version | MQTT | Bytecode target |
|-------------------|---------------|------|-----------------|
| `0.1.0-1.20`       | 1.20.x        | 3.1.1, 5.0 | Java 11 |

The connector is compiled to Java 11 bytecode, matching the runtime required by this Flink line.
Flink 1.20 itself requires Java 11 or newer.

## Installation

```xml
<dependency>
  <groupId>io.github.skyebefreeman</groupId>
  <artifactId>flink-connector-mqtt</artifactId>
  <version>0.1.0-1.20</version>
</dependency>
```

The Flink dependencies are `provided`: use the Flink distribution that matches your cluster. The
HiveMQ client and its own dependencies (Netty, RxJava, ...) are bundled into the connector jar and
relocated under `io.github.skyebefreeman.flink.connector.mqtt.shaded`, so the jar can go straight
into `lib/` without shadowing the versions Flink or another connector already uses. For a Flink
cluster, build a shaded job JAR or add the connector to `lib/`.

## Quick start

```java
import io.github.skyebefreeman.flink.connector.mqtt.MqttSink;
import io.github.skyebefreeman.flink.connector.mqtt.Qos;
import java.nio.charset.StandardCharsets;

MqttSink<DeviceEvent> sink =
        MqttSink.<DeviceEvent>builder()
                .setEndpoint("tcp://broker.example.com:1883")
                .setClientIdPrefix("flink-device-events-")
                .setTopicSelector(event -> "devices/" + event.getDeviceId() + "/events")
                .setSerializationSchema(event -> event.toJson().getBytes(StandardCharsets.UTF_8))
                .setQos(Qos.AT_LEAST_ONCE)
                .setMaxInFlight(128)
                .build();

stream.sinkTo(sink);
```

With authentication and TLS:

```java
MqttSink<DeviceEvent> sink =
        MqttSink.<DeviceEvent>builder()
                .setEndpoint("ssl://broker.example.com:8883")
                .setUsername("flink")
                .setPassword(System.getenv("MQTT_PASSWORD"))
                .setTlsConfig(
                        TlsConfig.builder()
                                .trustStore("/etc/flink/mqtt/truststore.jks", "changeit")
                                .build())
                .setTopicSelector(event -> "devices/" + event.getDeviceId() + "/events")
                .setSerializationSchema(event -> event.toJson().getBytes(StandardCharsets.UTF_8))
                .build();
```

## Configuration

Only `setEndpoint`, `setTopicSelector` and `setSerializationSchema` are mandatory.

| Setting | Default | Description |
|---|---|---|
| `setEndpoint(String)` | required | `tcp://host:port`, `ssl://host:port`, or bare `host:port`. Default port is 1883 (TCP) / 8883 (TLS). |
| `setTopicSelector(TopicSelector)` | required | Computes the MQTT topic for each record. Wildcards (`+`, `#`) and empty topics are rejected. |
| `setSerializationSchema(SerializationSchema)` | required | Serialises each record into the payload. Must not return `null`. |
| `setClientIdPrefix(String)` | `flink-mqtt-` | Client id prefix. The subtask id and a random suffix are appended. |
| `setUsername(String)` / `setPassword(String)` | `null` | MQTT credentials. The password never appears in `toString()` or logs. |
| `setTlsConfig(TlsConfig)` | JVM defaults | Trust/key material for `ssl://` endpoints. Setting this on a `tcp://` endpoint is rejected at build time. |
| `setMqttVersion(MqttVersion)` | `MQTT_3_1_1` | `MQTT_3_1_1` or `MQTT_5`. |
| `setQos(Qos)` | `AT_LEAST_ONCE` | `AT_MOST_ONCE`, `AT_LEAST_ONCE`, `EXACTLY_ONCE`. |
| `setRetained(boolean)` | `false` | Publish with the MQTT retain flag. |
| `setUserProperties(Map)` | empty | MQTT 5 user properties attached to every PUBLISH. Requires `MQTT_5`. |
| `setUserPropertiesSelector(UserPropertiesSelector)` | none | Computes the MQTT 5 user properties per record. Requires `MQTT_5`; replaces `setUserProperties`. |
| `setFailurePolicy(FailurePolicy)` | `retryThenFail(30s)` | What happens when a record cannot be published. |
| `setMaxInFlight(int)` | `256` | Maximum number of PUBLISH calls awaiting acknowledgement. |
| `setMaxPending(int)` | `20000` | Maximum accepted but unfinished records, including retries and in-flight ones. |
| `setOverflowStrategy(OverflowStrategy)` | `BLOCK` | `BLOCK` applies backpressure; `DROP` drops the incoming record and counts it. |
| `setFlushTimeout(Duration)` | `30s` | How long `flush()` waits before letting a checkpoint proceed. |
| `setConnectTimeout(Duration)` | `10s` | TCP connect timeout. |
| `setKeepAlive(Duration)` | `60s` | MQTT keep-alive interval. |
| `setAutomaticReconnect(boolean)` | `true` | Let the client reconnect with exponential backoff. |
| `setReconnectInitialDelay(Duration)` | `1s` | First reconnect delay before the backoff doubles. |
| `setReconnectMaxDelay(Duration)` | `120s` | Upper bound of the reconnect backoff. The client adds up to 25% jitter on top. |
| `setInitialRetryBackoff(Duration)` | `100ms` | First retry delay for a failed record. |
| `setMaxRetryBackoff(Duration)` | `10s` | Upper bound for the per-record retry delay. |
| `setKeySelector(KeySelector)` | none | Enables per-key single-flight ordering. |

## Delivery guarantees

The sink is **at-least-once**.

- `write()` hands the record to the client and returns; it does not wait for the broker.
- `flush()` (called by Flink before a checkpoint completes) waits for every pending record to be
  acknowledged, up to `flushTimeout`. If the timeout expires, the checkpoint still proceeds and the
  records are replayed after recovery — this is why the guarantee is at-least-once rather than
  exactly-once. At the end of a bounded input (`endOfInput=true`) there is no recovery, so a timed-out
  flush fails the job instead of completing it with missing records.
- On `close()` the writer flushes, disconnects and releases the client; an interrupt during the
  flush still runs the full teardown.

Publishing is only counted as successful once the broker has acknowledged it: QoS 1/2 produce a
PUBACK/PUBREC, and QoS 0 completes when the client has written the packet. With QoS 0 a message can
still be lost between the client and the broker; use QoS 1 or higher when that matters.

## Failure handling

A failure is first classified:

- **Non-retryable**: authentication failures, invalid topics, oversized packets, malformed
  messages. These go straight to the terminal action — retrying them only wastes the budget.
- **Retryable**: connection loss, timeouts, session expiry, transient server errors and unknown
  network failures.

Retryable failures are retried with exponential backoff and jitter until one of these happens:

1. the record's retry budget (`FailurePolicy.retryThenDrop` / `retryThenFail`) is exhausted, or
2. 100 attempts have been made (a safety net against a misconfigured budget).

Then the policy's terminal action applies:

| Policy | Retries | On exhaustion |
|---|---|---|
| `FailurePolicy.fail()` | none | Fails the task on the first failure. |
| `FailurePolicy.retryThenDrop(Duration)` | within the budget | Drops the record, increments `dropped`, keeps the task running. |
| `FailurePolicy.retryThenFail(Duration)` | within the budget | Fails the task so Flink restarts and replays from the checkpoint. |

Use `retryThenDrop` only when losing a record is acceptable; it is the only policy that does not
stop the job on a permanent failure.

## Per-key ordering

MQTT guarantees ordering only per client and per topic. Enabling `setKeySelector` gives per-key
ordering inside a sink subtask:

```java
MqttSink<DeviceEvent> sink =
        MqttSink.<DeviceEvent>builder()
                .setEndpoint("tcp://broker:1883")
                .setTopicSelector(event -> "devices/" + event.getDeviceId() + "/state")
                .setSerializationSchema(DeviceEvent::toJsonBytes)
                .setKeySelector(DeviceEvent::getDeviceId)
                .build();
```

Records with the same key are published strictly one after another, and a record that is being
retried keeps its place at the head of its key's queue, so later records of the same key cannot
overtake it. Key the upstream stream by the same key (`stream.keyBy(...)`) so records of one key
arrive at the same subtask.

## Metrics

Every writer registers these metrics in the sink's metric group:

| Metric | Type | Meaning |
|---|---|---|
| `sent` | Counter | Records acknowledged by the broker. |
| `failed` | Counter | Records that failed terminally and failed the task. |
| `retried` | Counter | Publish attempts that were retried. |
| `dropped` | Counter | Records dropped after exhausting the retry budget, dropped because the pending queue was full, or dropped because the writer closed while they were backing off. |
| `inflight` | Gauge | PUBLISH calls currently awaiting acknowledgement. |
| `pending` | Gauge | Accepted records not yet finished, including retries. |
| `flushTimeout` | Counter | Checkpoint flushes that gave up after `flushTimeout`. |
| `reconnect` | Counter | Client reconnections after the initial connection. |

A non-zero `flushTimeout` and a rising `pending` gauge together indicate that the broker cannot keep
up; a rising `dropped` counter means records are being lost.

## MQTT 5

```java
MqttSink<DeviceEvent> sink =
        MqttSink.<DeviceEvent>builder()
                .setEndpoint("tcp://broker:1883")
                .setMqttVersion(MqttVersion.MQTT_5)
                .setUserProperties(Collections.singletonMap("tenant", "acme"))
                .setTopicSelector(event -> "devices/" + event.getDeviceId() + "/events")
                .setSerializationSchema(DeviceEvent::toJsonBytes)
                .build();
```

With MQTT 5, PUBACK/PUBREC reason codes decide whether a failure is retryable: "not authorized",
"topic name invalid", "packet too large", "payload format invalid", "retain not supported",
"QoS not supported", "malformed packet" and "protocol error" are terminal.

When a downstream system expects per-message properties — for example a `$__messageId` that must be
unique per record — use `setUserPropertiesSelector`. It is called once per record; returning `null`
publishes that record without user properties. Keys and values must not be null, otherwise the
record fails with an `IOException`. It replaces `setUserProperties` when both are set.

```java
MqttSink<DeviceEvent> sink =
        MqttSink.<DeviceEvent>builder()
                .setEndpoint("tcp://broker:1883")
                .setMqttVersion(MqttVersion.MQTT_5)
                .setUserPropertiesSelector(
                        event -> Collections.singletonMap("$__messageId", event.getId()))
                .setTopicSelector(event -> "devices/" + event.getDeviceId() + "/events")
                .setSerializationSchema(DeviceEvent::toJsonBytes)
                .build();
```

## Credentials and the job graph

`setPassword` stores the password as a plain field of the serialized sink, so it is part of the job
graph and stays readable to anyone who can open the job in the Flink UI. The connector does not log
it and keeps it out of `toString()`, but it cannot hide it from the job graph. Use a
job-dedicated MQTT account with the narrowest possible permissions, and restrict access to the job
artifacts.

## Building from source

Requires JDK 11 and Maven 3.8.6+.

```bash
mvn verify                 # unit tests + embedded-broker integration tests
mvn -DskipTests package    # jar only
```

Integration tests use an embedded [Moquette](https://github.com/moquette-io/moquette) broker, so
they need no Docker. The MQTT 5 test starts EMQX in a container and is skipped automatically when
Docker is unavailable.

## Limitations

- At-least-once only: no transactional or exactly-once publishing.
- TLS material is read from local files on every TaskManager; the connector does not bundle
  certificates.
- No Table API / SQL connector yet — DataStream only.

## License

[Apache License 2.0](LICENSE).

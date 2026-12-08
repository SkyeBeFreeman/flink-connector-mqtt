# Apache Flink MQTT Connector

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Flink](https://img.shields.io/badge/Flink-1.20.x-orange.svg)](https://flink.apache.org)
[![MQTT](https://img.shields.io/badge/MQTT-3.1.1%20%7C%205.0-brightgreen.svg)](https://mqtt.org)

[English](README.md) | 简体中文

面向 [DataStream](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/overview/)
的 MQTT Sink 连接器，支持**按记录选择 topic**。

Apache Flink 官方提供了 Kafka、Pulsar、Elasticsearch 等大量连接器，但没有 MQTT 连接器。本项目基于
[HiveMQ MQTT Client](https://github.com/hivemq/hivemq-mqtt-client) 实现了一个小而轻的 sink 来补上这个空白。

## 特性

- **按记录选择 topic**：每条记录通过 `TopicSelector` 计算 topic，一个 sink 即可分发到任意 topic 层级
  （例如每台设备一个 topic）。
- **at-least-once 语义**：checkpoint 时 flush 未完成的发布；故障恢复后从上一个 checkpoint 重放。
- **有界在途窗口**：限制同时等待 broker 确认的 PUBLISH 数量，既控制内存也避免串行化整条流。
- **可配置的失败处理**：快速失败 / 重试后丢弃 / 重试后失败，支持按记录的 retry budget 和带抖动的指数退避。
- **可选的按 key 顺序**：配置 `KeySelector` 后，同一 key 的记录严格串行发布，保持 Flink 的投递顺序。
- **MQTT 5.0 与 3.1.1**：可选协议版本；MQTT 5 支持 user properties，并按 reason code 区分可重试错误。
- **TLS 与认证**：用户名/密码，以及 JKS/PKCS12 证书材料。
- **指标**：sent / failed / retried / dropped / inflight / pending / flushTimeout / reconnect。

## 兼容性

| Connector 版本 | Flink 版本 | MQTT | 字节码目标 |
|---|---|---|---|
| `0.1.0-1.20` | 1.20.x | 3.1.1, 5.0 | Java 11 |

连接器编译为 Java 11 字节码，与该 Flink 线要求的运行时版本一致。Flink 1.20 本身要求 Java 11 及以上。

## 引入依赖

```xml
<dependency>
  <groupId>io.github.skyebefreeman</groupId>
  <artifactId>flink-connector-mqtt</artifactId>
  <version>0.1.0-1.20</version>
</dependency>
```

Flink 相关依赖是 `provided` 作用域，请使用与集群一致的 Flink 发行版。HiveMQ 客户端及其自身依赖
（Netty、RxJava 等）都已打进连接器 jar，并重定位到
`io.github.skyebefreeman.flink.connector.mqtt.shaded` 下，因此可以直接放进 `lib/`，不会遮蔽 Flink
或其他连接器已经在用的版本。提交到 Flink 集群时，请打包成 shaded job JAR，或把连接器放进 `lib/`。

## 快速开始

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

带认证与 TLS：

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

## 配置项

只有 `setEndpoint`、`setTopicSelector`、`setSerializationSchema` 是必填的。

| 配置 | 默认值 | 说明 |
|---|---|---|
| `setEndpoint(String)` | 必填 | `tcp://host:port`、`ssl://host:port` 或裸 `host:port`；默认端口 1883（TCP）/ 8883（TLS）。 |
| `setTopicSelector(TopicSelector)` | 必填 | 为每条记录计算 MQTT topic。通配符（`+`、`#`）和空 topic 会被拒绝。 |
| `setSerializationSchema(SerializationSchema)` | 必填 | 将记录序列化为 payload，不允许返回 `null`。 |
| `setClientIdPrefix(String)` | `flink-mqtt-` | client id 前缀，实际 id 会追加 subtask id 和随机后缀。 |
| `setUsername(String)` / `setPassword(String)` | `null` | MQTT 认证信息；密码不会出现在 `toString()` 或日志中。 |
| `setTlsConfig(TlsConfig)` | JVM 默认 | `ssl://` 端点的信任库/密钥库。与 `tcp://` 端点一起设置会被拒绝。 |
| `setMqttVersion(MqttVersion)` | `MQTT_3_1_1` | `MQTT_3_1_1` 或 `MQTT_5`。 |
| `setQos(Qos)` | `AT_LEAST_ONCE` | `AT_MOST_ONCE` / `AT_LEAST_ONCE` / `EXACTLY_ONCE`。 |
| `setRetained(boolean)` | `false` | 发布时携带 retain 标记。 |
| `setUserProperties(Map)` | 空 | 每条 PUBLISH 携带的 MQTT 5 user properties，要求 `MQTT_5`。 |
| `setUserPropertiesSelector(UserPropertiesSelector)` | 无 | 按记录计算 MQTT 5 user properties，要求 `MQTT_5`；设置后替代 `setUserProperties`。 |
| `setFailurePolicy(FailurePolicy)` | `retryThenFail(30s)` | 记录无法发布时的处理策略。 |
| `setMaxInFlight(int)` | `256` | 同时等待确认的 PUBLISH 上限。 |
| `setMaxPending(int)` | `20000` | 已接收但未完成的记录上限（含重试中和在途记录）。 |
| `setOverflowStrategy(OverflowStrategy)` | `BLOCK` | `BLOCK` 施加背压；`DROP` 丢弃新记录并计数。 |
| `setFlushTimeout(Duration)` | `30s` | `flush()` 等待的最长时间，超时后 checkpoint 继续推进。 |
| `setConnectTimeout(Duration)` | `10s` | TCP 连接超时。 |
| `setKeepAlive(Duration)` | `60s` | MQTT keep-alive 间隔。 |
| `setAutomaticReconnect(boolean)` | `true` | 是否由客户端按指数退避自动重连。 |
| `setReconnectInitialDelay(Duration)` | `1s` | 重连退避翻倍前的首次延迟。 |
| `setReconnectMaxDelay(Duration)` | `120s` | 重连退避上限；客户端会在此基础上再加最多 25% 的抖动。 |
| `setInitialRetryBackoff(Duration)` | `100ms` | 失败记录的首次重试延迟。 |
| `setMaxRetryBackoff(Duration)` | `10s` | 单条记录重试延迟的上限。 |
| `setKeySelector(KeySelector)` | 无 | 开启按 key 的串行发布（single-flight）。 |

## 投递语义

本连接器提供 **at-least-once** 语义。

- `write()` 把记录交给客户端后立即返回，不等待 broker。
- `flush()`（Flink 在 checkpoint 完成前调用）会等待所有未完成记录被确认，最长等待 `flushTimeout`。
  超时后 checkpoint 仍然推进，这些记录会在恢复后重放——这也是语义是 at-least-once 而不是 exactly-once
  的原因。有界输入结束时（`endOfInput=true`）没有恢复可言，此时 flush 超时会抛出异常让作业失败，
  而不是带着缺口成功结束。
- `close()` 时会 flush、断开连接并释放客户端；flush 被中断时也会先完成清理。

只有 broker 确认后才计为成功：QoS 1/2 对应 PUBACK/PUBREC，QoS 0 在客户端写出报文后即完成。使用 QoS 0 时，
消息仍可能在客户端与 broker 之间丢失；对可靠性有要求时请使用 QoS 1 及以上。

## 失败处理

失败会先被分类：

- **不可重试**：认证失败、topic 非法、报文过大、格式错误等。直接进入终态处理——重试只会白白消耗预算。
- **可重试**：连接断开、超时、会话过期、broker 临时错误，以及未知的网络异常。

可重试失败会按带抖动的指数退避重试，直到以下任一条件满足：

1. 记录的 retry budget（`FailurePolicy.retryThenDrop` / `retryThenFail`）耗尽；
2. 已尝试 100 次（防止 retry budget 配置失误的兜底）。

之后执行策略定义的终态动作：

| 策略 | 是否重试 | 预算耗尽后 |
|---|---|---|
| `FailurePolicy.fail()` | 不重试 | 第一次失败即让任务失败。 |
| `FailurePolicy.retryThenDrop(Duration)` | 预算内重试 | 丢弃记录，`dropped` 计数 +1，任务继续运行。 |
| `FailurePolicy.retryThenFail(Duration)` | 预算内重试 | 任务失败，由 Flink 重启并从 checkpoint 重放。 |

只有在可以接受丢数据时才使用 `retryThenDrop`，它是唯一不会因永久性失败而停止作业的策略。

## 按 key 保证顺序

MQTT 本身只保证单个客户端、单个 topic 内的顺序。配置 `setKeySelector` 可以在 sink 的 subtask 内获得
按 key 的顺序：

```java
MqttSink<DeviceEvent> sink =
        MqttSink.<DeviceEvent>builder()
                .setEndpoint("tcp://broker:1883")
                .setTopicSelector(event -> "devices/" + event.getDeviceId() + "/state")
                .setSerializationSchema(DeviceEvent::toJsonBytes)
                .setKeySelector(DeviceEvent::getDeviceId)
                .build();
```

同一 key 的记录严格串行发布；正在重试的记录会保留在该 key 队列的头部，后续同 key 记录无法越过它。
建议上游用同一个 key 做 `keyBy`，保证同一 key 的记录进入同一个 subtask。

## 指标

每个 writer 会在 sink 的 metric group 下注册：

| 指标 | 类型 | 含义 |
|---|---|---|
| `sent` | Counter | 已被 broker 确认的记录数。 |
| `failed` | Counter | 终态失败并导致任务失败的记录数。 |
| `retried` | Counter | 被重试的发布次数。 |
| `dropped` | Counter | 重试预算耗尽被丢弃、因 pending 队列满被丢弃，或关闭时仍在退避而丢弃的记录数。 |
| `inflight` | Gauge | 当前等待确认的 PUBLISH 数量。 |
| `pending` | Gauge | 已接收但未完成（含重试中）的记录数。 |
| `flushTimeout` | Counter | 因 `flushTimeout` 而放弃等待的 checkpoint flush 次数。 |
| `reconnect` | Counter | 首次连接之后的重连次数。 |

`flushTimeout` 持续增长且 `pending` 居高不下，说明 broker 处理不过来；`dropped` 增长则说明正在丢数据。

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

在 MQTT 5 下，PUBACK/PUBREC 的 reason code 决定失败是否可重试：not authorized、topic name invalid、
packet too large、payload format invalid、retain not supported、QoS not supported、malformed packet、
protocol error 均视为终态失败。

如果下游需要逐条不同的属性——例如每条记录都必须带唯一的 `$__messageId`——使用
`setUserPropertiesSelector`。它按记录调用一次；返回 `null` 表示该条不带 user properties。key 和
value 都不能为 `null`，否则该条记录会以 `IOException` 失败。两者同时配置时，selector 优先。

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

## 凭据与 JobGraph

`setPassword` 把密码作为 sink 的普通字段序列化，因此它会进入 JobGraph，能打开 Flink Web UI 作业详情
的人都能看到明文。连接器不会把它写进日志，也让它不出现在 `toString()` 中，但无法把它从 JobGraph 里
隐藏。请使用权限最小的作业专用 MQTT 账号，并限制作业产物的访问权限。

## 从源码构建

需要 JDK 11 和 Maven 3.8.6+。

```bash
mvn verify                 # 单元测试 + 嵌入式 broker 集成测试
mvn -DskipTests package    # 只打 jar
```

集成测试使用嵌入式 [Moquette](https://github.com/moquette-io/moquette) broker，无需 Docker；
MQTT 5 的测试会在容器里启动 EMQX，Docker 不可用时自动跳过。

## 已知限制

- 仅支持 at-least-once，不支持事务或 exactly-once 发布。
- TLS 材料在每台 TaskManager 的本地路径读取，连接器不内置证书。
- 暂未提供 Table API / SQL 连接器，仅支持 DataStream。

## 许可证

[Apache License 2.0](LICENSE)。

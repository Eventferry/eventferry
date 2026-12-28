---
title: "Kafka settings for Rust: TLS, SASL and topics"
description: "Configure the Kafka publisher of the eventferry crate: TLS, SASL/SCRAM, compression, transactional ids, topic creation and a health check for readiness."
---

# Kafka settings for Rust

The publisher is built on [`rdkafka`](https://crates.io/crates/rdkafka), and so on librdkafka. `KafkaConfig::new(brokers)` starts with safe defaults: an idempotent producer, `acks=all` and the partitioner of the Java client. Everything else is a librdkafka property that you pass with `set`.

---

## TLS and SASL

TLS and SCRAM need the cargo feature `kafka-ssl`, or `kafka-ssl-vendored` to build OpenSSL from source:

```toml
eventferry = { version = "0.2", features = ["postgres", "kafka-ssl"] }
```

```rust
use eventferry::kafka::{KafkaConfig, KafkaPublisher};

fn publisher() -> Result<KafkaPublisher, std::env::VarError> {
    let mut config = KafkaConfig::new(["kafka-1:9093", "kafka-2:9093"])
        .set("security.protocol", "sasl_ssl")
        .set("sasl.mechanism", "SCRAM-SHA-512")
        .set("sasl.username", std::env::var("KAFKA_USER")?)
        .set("sasl.password", std::env::var("KAFKA_PASSWORD")?)
        .set("compression.codec", "lz4");
    config.client_id = "order-service".into();
    Ok(KafkaPublisher::new(config))
}
```

| You need | Set |
| --- | --- |
| TLS without a login | `security.protocol` = `ssl` |
| A certificate authority of your own | `ssl.ca.pem` = the PEM text |
| Client certificates (mTLS) | `ssl.certificate.pem` and `ssl.key.pem`, and `ssl.key.password` if the key has one |
| SASL `PLAIN` | `sasl.mechanism` = `PLAIN`, with `security.protocol` = `sasl_ssl` |

`PLAIN` also works without the TLS feature, but only over `sasl_plaintext`, which sends the password unencrypted. `OAUTHBEARER` and AWS MSK IAM are not available yet.

The `Debug` output of `KafkaConfig` shows only the keys you set, not their values, because they may be secrets.

---

## Defaults

| Property | Default |
| --- | --- |
| `client.id` | `eventferry` (field `client_id`) |
| `enable.idempotence` | `true` |
| `acks` | `all` |
| `message.timeout.ms` | `20000` |
| `compression.codec` | `none`. `zstd` needs the feature `kafka-zstd`. |
| `partitioner` | `murmur2_random`, as in the Java client and kafkajs |
| `transactional.id` | off (field `transactional_id`) |
| `transaction.timeout.ms` | `60000`, when `transactional_id` is set |

A key you set wins over a default. For all others the [defaults of librdkafka](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) apply.

`message.timeout.ms` is short on purpose. A record that is not delivered after 20 seconds fails, well before the 60 seconds after which another relay may take it. Read [A slow publish can send twice](/rust/delivery-and-errors#a-slow-publish-can-send-twice) before you raise it.

---

## Transactional producer

Set the field `transactional_id`, and each batch is written in one Kafka transaction. Consumers that read with `isolation.level=read_committed` then see all of it or nothing.

**Give every running instance an id of its own**, for example from the pod name:

```rust
use eventferry::kafka::KafkaConfig;

fn config() -> Result<KafkaConfig, std::env::VarError> {
    let mut config = KafkaConfig::new(["localhost:9092"]);
    config.transactional_id = Some(std::env::var("POD_NAME")?);
    Ok(config)
}
```

If two instances share an id, the second one fences the first. The first relay puts its rows back and ends with an error of the kind `Fenced`, and the other one goes on alone. No event is lost.

A transaction does not make delivery exactly once. The database and Kafka still commit separately, so a crash between the two repeats the batch. Consumers must [deduplicate](/rust/delivery-and-errors#deduplicate-by-message-id) either way.

---

## Create topics at the start

`KafkaAdmin` takes the same settings as the publisher. `ensure_topics` creates the topics that are missing and leaves the others alone:

```rust
use eventferry::BoxError;
use eventferry::kafka::{KafkaAdmin, KafkaConfig, TopicSpec};

async fn prepare(config: &KafkaConfig) -> Result<(), BoxError> {
    KafkaAdmin::new(config.clone())
        .ensure_topics([
            TopicSpec::new("orders")
                .partitions(12)
                .replication_factor(3),
            TopicSpec::new("orders.dlq").set("retention.ms", "2592000000"), // 30 days
        ])
        .await
}
```

- What you leave out is up to the broker. For partitions and replication this needs Kafka 2.4 or later.
- All instances may call it at once when they start.
- With ACLs, the client needs `Describe` on the topics and `Create` for the missing ones.
- `TopicSpec::grow_partitions` also adds partitions to an existing topic. That can break the order of an aggregate, see [When is the order kept?](/rust/delivery-and-errors#when-is-the-order-kept)

If your service may not create topics, let it check them instead. The relay then ends at the start, before it claims a row, and the error names every topic that is missing:

```rust
use eventferry::kafka::KafkaConfig;

fn config() -> KafkaConfig {
    let mut config = KafkaConfig::new(["localhost:9092"]);
    config.validate_topics = vec!["orders".into(), "orders.dlq".into()];
    config
}
```

---

## Health check

```rust
use std::time::Duration;

use eventferry::kafka::KafkaAdmin;

async fn is_ready(admin: &KafkaAdmin) -> bool {
    admin.health_check(Duration::from_secs(5)).await.is_ok()
}
```

It connects, asks for the cluster id and returns how long that took. This shows that Kafka can be reached and accepts the login, not that a topic can be written to.

- Use it for readiness, not for liveness. A restart does not bring Kafka back.
- Each call opens a connection. Ask every few seconds, not on every request.

---

## Large messages

librdkafka refuses messages above 1,000,000 bytes by default. Raise `message.max.bytes` with `set`, and `max.message.bytes` on the topic and on its dead-letter topic.

---

## Related pages

- [Delivery and errors](/rust/delivery-and-errors)
- [Rust outbox quick start](/rust/getting-started)
- [`KafkaConfig` on docs.rs](https://docs.rs/eventferry/latest/eventferry/kafka/struct.KafkaConfig.html)
- [How the options of the Node.js publisher map to these settings](https://github.com/Eventferry/rustferry#kafka-settings)

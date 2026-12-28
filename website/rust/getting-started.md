---
title: "Rust outbox quick start: sqlx and Kafka"
description: "Build a transactional outbox in Rust in four steps: start Postgres and Kafka, add the crate, enqueue an event in a sqlx transaction and run the relay."
---

# Rust outbox quick start

This page takes you from an empty project to an event in Kafka. It uses PostgreSQL and `sqlx`. For the other databases, do the same steps with the code from [MySQL and MariaDB](/rust/mysql-to-kafka) or [SQL Server](/rust/sql-server-to-kafka).

New to the pattern? [Transactional outbox in Rust](/rust/) explains why it exists.

---

## Requirements

- Rust 1.94 or later.
- A C toolchain. The Kafka client, librdkafka, is compiled from source, so the first build takes a while.
- PostgreSQL 13 or later, and Kafka or Redpanda. Step 1 starts both with Docker.

---

## 1. Start Postgres and Kafka

Skip this step if you have both. Otherwise save this as `docker-compose.yml`:

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_PASSWORD: postgres
    ports:
      - "5433:5432"

  redpanda: # speaks the Kafka protocol
    image: redpandadata/redpanda:latest
    command:
      - redpanda
      - start
      - --mode=dev-container
      - --smp=1
      - --kafka-addr=PLAINTEXT://0.0.0.0:9092
      - --advertise-kafka-addr=PLAINTEXT://localhost:9092
    ports:
      - "9092:9092"
```

```bash
docker compose up -d
```

---

## 2. Add the crate

```toml
[dependencies]
eventferry = { version = "0.2", features = ["postgres", "kafka"] }
sqlx = { version = "0.9", default-features = false, features = ["runtime-tokio", "postgres", "tls-rustls"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal"] }
serde_json = "1"
```

Your `sqlx` must be a 0.9 release, because `enqueue` takes a `sqlx::Transaction`. eventferry turns on no TLS feature of `sqlx`; pick `tls-rustls` or `tls-native-tls` yourself.

No cargo feature of eventferry is on by default:

| Feature | What it adds |
| --- | --- |
| `postgres` | `PostgresStore`, `PostgresNotifyWaker` and the SQL for the table |
| `mysql` | `MysqlStore` for MySQL and MariaDB, and the SQL for the table |
| `mssql` | `MssqlStore` for SQL Server, and the SQL for the table |
| `kafka` | `KafkaPublisher`, `KafkaAdmin` and `KafkaConfig` |
| `kafka-ssl` | TLS and SASL/SCRAM to the brokers, with the OpenSSL of your system |
| `kafka-ssl-vendored` | The same, with OpenSSL built from source |
| `kafka-zstd` | The `zstd` compression codec |

---

## 3. Write an order and its event

Put this into `src/main.rs`:

```rust
use eventferry::kafka::{KafkaAdmin, KafkaConfig, KafkaPublisher, TopicSpec};
use eventferry::postgres::{PostgresStore, create_migration_sql};
use eventferry::{BoxError, OutboxMessage, OutboxRecord, Relay, RelayHooks};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;

/// Prints each record once Kafka has accepted it.
struct Log;

impl RelayHooks for Log {
    fn on_published(&self, record: &OutboxRecord) {
        println!("published {} to {}", record.message_id, record.topic);
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&std::env::var("DATABASE_URL")?)
        .await?;

    // The outbox table and a business table. Both statements are safe to repeat.
    sqlx::raw_sql(sqlx::AssertSqlSafe(create_migration_sql("orders_outbox")?))
        .execute(&pool)
        .await?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, total_cents BIGINT NOT NULL)",
    )
    .execute(&pool)
    .await?;
    let store = PostgresStore::new(pool.clone()).table("orders_outbox")?;

    // Create the topics that are missing.
    let kafka = KafkaConfig::new(std::env::var("KAFKA_BROKERS")?.split(','));
    KafkaAdmin::new(kafka.clone())
        .ensure_topics([TopicSpec::new("orders"), TopicSpec::new("orders.dlq")])
        .await?;

    // The order and its event commit together, or not at all.
    let mut tx = pool.begin().await?;
    let id: String = sqlx::query_scalar(
        "INSERT INTO orders (id, total_cents) VALUES (gen_random_uuid()::text, 4200) RETURNING id",
    )
    .fetch_one(&mut *tx)
    .await?;
    let event = json!({ "id": id, "total_cents": 4200 });
    store
        .enqueue(&mut tx, OutboxMessage::new("orders", "order", &id, event))
        .await?;
    tx.commit().await?;

    // Move the outbox to Kafka until Ctrl-C. The batch in hand is finished first.
    Relay::new(store, KafkaPublisher::new(kafka))
        .dlq_topic("orders.dlq")
        .hooks(Log)
        .run_until(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
}
```

The arguments of `OutboxMessage::new` are the topic, the kind of aggregate, its id and the payload. The id becomes the Kafka key, so all events of one order stay in order.

---

## 4. Run it

```bash
DATABASE_URL=postgres://postgres:postgres@localhost:5433/postgres \
KAFKA_BROKERS=localhost:9092 \
cargo run
```

The program prints a line like this, and goes on running until you press Ctrl-C:

```text
published 0b0f6c0e-6d5e-4b8e-9a53-0d6a3f6f3b0a to orders
```

Read the event back from Kafka:

```bash
docker compose exec redpanda rpk topic consume orders --num 1
```

The value is your payload as JSON. The headers carry `message-id`, `aggregate-type`, `aggregate-id` and `content-type`.

---

## From the example to a service

In a real service, `enqueue` sits in your request handler, inside its transaction. The relay runs beside it as a Tokio task, or in a process of its own. Four things to know:

**It survives outages.** If the database or Kafka goes away while the relay runs, it logs the error and carries on.

**Two errors end it.** `run` and `run_until` return an error if Kafka cannot be reached at the start, or if another instance has taken over the relay's `transactional_id`. Watch the task and build a new relay to go on:

```rust
use std::time::Duration;

use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::postgres::PostgresStore;
use eventferry::{BoxError, PublishError, PublishErrorKind, Relay};

/// Keeps a relay running until another instance takes over its transactional id.
async fn keep_running(store: PostgresStore, config: KafkaConfig) -> Result<(), BoxError> {
    loop {
        let publisher = KafkaPublisher::new(config.clone());
        if let Err(error) = Relay::new(store.clone(), publisher).run().await {
            let kind = error.downcast_ref::<PublishError>().map(|e| e.kind);
            if kind == Some(PublishErrorKind::Fenced) {
                // A new relay with the same id would throw the other instance out in turn.
                return Err(error);
            }
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}
```

**Stop it with `run_until`.** The batch in hand finishes, then the publisher disconnects. If you drop the future of `run` instead, a batch can be cut short, and its rows are sent again after 60 seconds.

**Install a `tracing` subscriber.** The relay logs a warning for every failed publish and an error for every record it gives up. Without a subscriber, such as `tracing-subscriber`, you will not see them. It never logs the payload.

---

## Next steps

- [PostgreSQL to Kafka in Rust](/rust/postgres-to-kafka): wake-ups without polling, cleaning up old rows, use with Diesel or SeaORM.
- [Delivery and errors](/rust/delivery-and-errors): duplicates, retries and dead rows.
- [Kafka settings](/rust/kafka-settings): TLS, SASL, transactions, topics.

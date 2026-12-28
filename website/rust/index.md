---
title: Transactional outbox in Rust
description: "Implement the transactional outbox pattern in Rust: write data and events in one sqlx or tiberius transaction, and let a relay publish them to Kafka."
---

# Transactional outbox in Rust

The crate [`eventferry`](https://crates.io/crates/eventferry) implements the transactional outbox pattern for Rust services on PostgreSQL, MySQL, MariaDB and SQL Server. You write an event into an outbox table in the same transaction as your data. A relay reads the table and publishes the events to Kafka or Redpanda, at least once and in order per aggregate.

It is the Rust version of the [`@eventferry/*` packages for Node.js](/transactional-outbox-nodejs). Both use the same table and send the same Kafka messages, so [relays of both kinds can share one table](/rust/with-nodejs).

```toml
[dependencies]
eventferry = { version = "0.2", features = ["postgres", "kafka"] }
```

Ready to try it? Go to [Getting started](/rust/getting-started).

---

## Why not send to Kafka right after the commit?

Because the two steps can disagree. This is the **dual-write problem**:

```rust
tx.commit().await?;
// If the process dies here, the order exists and its event is lost.
producer.send(record, Duration::from_secs(5)).await?;
```

Turning the steps around does not help. If you send first and the transaction then rolls back, you have announced an order that does not exist. A retry around `send` does not help either, because a process that has crashed does not retry.

The outbox closes the gap. The event becomes a row, and the row commits or rolls back with the order:

```rust
let mut tx = pool.begin().await?;
// ... insert the order with `&mut *tx` ...
store
    .enqueue(&mut tx, OutboxMessage::new("orders", "order", &order_id, payload))
    .await?;
tx.commit().await?;
```

An event exists if, and only if, its transaction committed. Sending it is the job of the relay, which tries again when Kafka is away. If it has to give up, the event goes to a [dead-letter topic](/rust/delivery-and-errors#dead-letter-topic), if you have set one.

---

## The moving parts

| Part | What it does | In the crate |
| --- | --- | --- |
| **Store** | Writes events inside your transaction, claims due rows, records what became of them. | `PostgresStore`, `MysqlStore`, `MssqlStore` |
| **Relay** | Claims a batch, publishes it, writes back the result. Retries with backoff. | `Relay` |
| **Publisher** | Talks to Kafka and tells the relay what each error means. | `KafkaPublisher`, on librdkafka |
| **Waker** | Optional. Wakes the relay when a row commits, instead of at the next poll. | `PostgresNotifyWaker` |

One event goes this way:

1. Your handler calls `store.enqueue` inside its transaction, and commits.
2. The relay claims the row. It takes only the oldest unfinished row of each aggregate, and skips rows that another relay holds.
3. The publisher sends the message with the aggregate id as the key, so one aggregate stays on one partition.
4. Kafka accepts it and the relay marks the row `done`. If Kafka refuses it, the relay tries again later, or gives up and copies it to a [dead-letter topic](/rust/delivery-and-errors#dead-letter-topic).

You can run as many relays on one table as you like. The relay can live in your service as a Tokio task, or in a process of its own.

`OutboxStore`, `Publisher`, `Serializer` and `WakeSource` are public traits. Implement one to use a database or a broker the crate does not cover.

---

## Which databases does it support?

| Database | Cargo feature | Driver | Versions | Guide |
| --- | --- | --- | --- | --- |
| PostgreSQL | `postgres` | `sqlx` 0.9 | 13 or later | [PostgreSQL to Kafka](/rust/postgres-to-kafka) |
| MySQL | `mysql` | `sqlx` 0.9 | 8.0.1 or later | [MySQL to Kafka](/rust/mysql-to-kafka) |
| MariaDB | `mysql` | `sqlx` 0.9 | 10.6 or later | [MySQL to Kafka](/rust/mysql-to-kafka) |
| SQL Server | `mssql` | `tiberius` 0.13 | 2016 SP1 or later | [SQL Server to Kafka](/rust/sql-server-to-kafka) |

The tests run on PostgreSQL 16, MySQL 8.0, MariaDB 10.11 and SQL Server 2022, with Apache Kafka 3.8 and Redpanda. Other versions are expected to work but are not tested.

---

## Do I need Debezium or Kafka Connect?

No. The relay is a library in your own binary: no JVM, no Connect cluster, no replication slot. It reads the outbox table with ordinary queries.

Debezium is the better choice if you need every row change of tables you do not control. eventferry publishes only what you `enqueue`. The [comparison with Debezium](/eventferry-vs-debezium) goes through the trade-offs; it was written for the Node.js packages, and its points about where the relay runs and what it publishes hold for Rust too.

---

## What the Rust version does not have yet

Some features exist only in the [Node.js packages](/packages) so far:

- streaming from the PostgreSQL WAL or the MySQL binlog,
- Service Broker and CDC wake-ups for SQL Server,
- Confluent Schema Registry (Avro, Protobuf, JSON Schema),
- AWS MSK IAM and `OAUTHBEARER` login.

Without them the relay polls, every 200 ms by default. On PostgreSQL, `LISTEN`/`NOTIFY` removes that wait.

---

## Where to go next

- [Getting started](/rust/getting-started): from `Cargo.toml` to an event in Kafka.
- [Delivery and errors](/rust/delivery-and-errors): what "at least once" means here, retries and dead rows. Read it before production.
- [Kafka settings](/rust/kafka-settings): TLS, SASL, topics and health checks.
- [API documentation on docs.rs](https://docs.rs/eventferry), [source on GitHub](https://github.com/Eventferry/rustferry).

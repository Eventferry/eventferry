---
title: MySQL and MariaDB to Kafka in Rust
description: "Publish events from MySQL 8 or MariaDB to Kafka in Rust with sqlx and a transactional outbox. Covers time zones, logins, JSON limits and deadlocks."
---

# MySQL and MariaDB to Kafka in Rust

`MysqlStore` writes an event into an outbox table inside your `sqlx` transaction, and a `Relay` publishes it to Kafka or Redpanda. It needs MySQL 8.0.1 or MariaDB 10.6, the first versions with `SKIP LOCKED`. The tests run on MySQL 8.0 and MariaDB 10.11.

---

## Install

```toml
[dependencies]
eventferry = { version = "0.2", features = ["mysql", "kafka"] }
sqlx = { version = "0.9", default-features = false, features = ["runtime-tokio", "mysql", "tls-rustls"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
serde_json = "1"
```

---

## Create the table, enqueue, relay

```rust
use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::mysql::{MysqlStore, create_migration_sql};
use eventferry::{BoxError, OutboxMessage, Relay};
use serde_json::json;

async fn run(url: &str) -> Result<(), BoxError> {
    let pool = sqlx::MySqlPool::connect(url).await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(create_migration_sql("orders_outbox")?))
        .execute(&pool)
        .await?;
    let store = MysqlStore::new(pool.clone()).table("orders_outbox")?;

    // In your request handler:
    let mut tx = pool.begin().await?;
    // ... write your business rows with `&mut *tx` ...
    let event = OutboxMessage::new("orders", "order", "order-1", json!({ "id": "order-1" }));
    store.enqueue(&mut tx, event).await?;
    tx.commit().await?;

    // In a background task:
    let publisher = KafkaPublisher::new(KafkaConfig::new(["localhost:9092"]));
    Relay::new(store, publisher)
        .dlq_topic("orders.dlq")
        .run()
        .await
}
```

The relay options are the same as [on PostgreSQL](/rust/postgres-to-kafka#run-the-relay), and you can run several relays on one table. There is no waker for MySQL: the relay finds new rows at its next poll, after 200 ms at most by default. `Relay::poll_interval` changes that.

To delete published rows, call [`purge_done`](/rust/postgres-to-kafka#clean-up-published-rows) from a task of your own.

---

## Things to check before production

### The login fails on MySQL 8

The default login method of MySQL 8 sends the password over TLS or encrypts it with RSA. Turn on a TLS feature of `sqlx`, or its feature `mysql-rsa` for a connection without TLS. Without either, the login fails with an error that names both.

It can work by chance for a while. Once another client has logged in, the server remembers the password until it restarts.

### Set the server's time zone to UTC

The table stores times without a zone. eventferry writes and compares them in the server's global `time_zone`, whatever the session uses. In a zone with daylight saving time, claims and retries are off by an hour when the clocks change. UTC avoids that.

If a Node.js relay works on the same table, do not set another session time zone in its pool.

### Send exact numbers as strings

MySQL can change the last digit of a JSON number that uses the full precision of an `f64`: `23.308445025757262` comes back as `23.308445025757266`. Amounts such as `1249.99` are safe. If every digit counts, send a string.

MariaDB refuses payloads nested 32 levels or deeper, and MySQL those deeper than 100. `enqueue` then returns an error, inside your transaction.

### Deadlocks

InnoDB can end a deadlock by rolling back either side. The store repeats its own statements when that happens. Your own transactions need the same care as always.

### Create the retention index once

MySQL has no `CREATE INDEX IF NOT EXISTS`. Run the output of `create_retention_index_sql` only once. The SQL of the table is safe to repeat.

### Purging and the binlog format

`purge_done` deletes under `READ COMMITTED`, which a server with `binlog_format=STATEMENT` refuses. `ROW` (the default of MySQL) and `MIXED` (the default of MariaDB) both work.

### Batch size

One claim takes at most 999 rows, even if `Relay::batch_size` is higher. The relay goes on with the next ones at once.

---

## Does it read the binlog?

No. The Rust relay reads the outbox table with queries. The Node.js packages can also [stream from the MySQL binlog](/mysql-binlog-to-kafka), and both kinds of relay can [work on one table](/rust/with-nodejs). In that case use `@eventferry/mysql` 3.5.1 or later.

---

## Related pages

- [Rust outbox quick start](/rust/getting-started)
- [Delivery and errors](/rust/delivery-and-errors)
- [Kafka settings](/rust/kafka-settings)

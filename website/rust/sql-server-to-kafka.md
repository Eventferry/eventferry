---
title: SQL Server to Kafka in Rust with tiberius
description: "Publish events from SQL Server to Kafka in Rust: a transactional outbox on the tiberius driver, with setup, TLS, transactions, pools and known limits."
---

# SQL Server to Kafka in Rust

`MssqlStore` writes an event into an outbox table inside your SQL Server transaction, and a `Relay` publishes it to Kafka or Redpanda. It uses the driver [`tiberius`](https://crates.io/crates/tiberius) 0.13, because `sqlx` has none for SQL Server. You need eventferry 0.2.2 or later.

The SQL needs SQL Server 2016 SP1 or later, with compatibility level 130 or higher. The tests run on SQL Server 2022, with `READ_COMMITTED_SNAPSHOT` off and on. Azure SQL and other versions are not tested.

---

## Install

```toml
[dependencies]
eventferry = { version = "0.2.2", features = ["mssql", "kafka"] }
tiberius = { version = "0.13", default-features = false, features = ["rustls"] }
tokio = { version = "1", features = ["macros", "net", "rt-multi-thread"] }
tokio-util = { version = "0.7", features = ["compat"] }
serde_json = "1"
```

eventferry turns on no TLS feature of `tiberius`, and without one the connection cannot be encrypted. The store was tried with `rustls`. The driver's default is `native-tls`, which does not work with SQL Server on macOS.

---

## Create the table, enqueue, relay

```rust
use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::mssql::{MssqlStore, create_migration_sql};
use eventferry::{BoxError, OutboxMessage, Relay};
use serde_json::json;
use tiberius::{Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

async fn run(connection_string: &str) -> Result<(), BoxError> {
    let config = Config::from_ado_string(connection_string)?;
    let tcp = TcpStream::connect(config.get_addr()).await?;
    tcp.set_nodelay(true)?;
    let mut client = Client::connect(config.clone(), tcp.compat_write()).await?;
    client
        .simple_query(create_migration_sql("orders_outbox", "dbo")?)
        .await?
        .into_results()
        .await?;
    // The store opens connections of its own with the same settings.
    let store = MssqlStore::new(config).table("orders_outbox")?;

    // In your request handler:
    client.begin_transaction().await?;
    // ... write your business rows here ...
    let event = OutboxMessage::new("orders", "order", "order-1", json!({ "id": "order-1" }));
    store.enqueue(&mut client, event).await?;
    client.commit_transaction().await?;

    // In a background task:
    let publisher = KafkaPublisher::new(KafkaConfig::new(["localhost:9092"]));
    Relay::new(store, publisher)
        .dlq_topic("orders.dlq")
        .run()
        .await
}
```

For a schema other than `dbo`, pass it to `create_migration_sql` and to `MssqlStore::schema`. The schema must exist.

The relay options are the same as [on PostgreSQL](/rust/postgres-to-kafka#run-the-relay). There is no waker for SQL Server: the relay finds new rows at its next poll, after 200 ms at most by default. To delete published rows, call [`purge_done`](/rust/postgres-to-kafka#clean-up-published-rows) from a task of your own; the index for it comes with the table.

---

## Transactions and pools

`tiberius` has no transaction type, so the compiler cannot check that you began one. The server does: without an open transaction, `enqueue` writes nothing and returns an error.

`enqueue` takes any `tiberius` connection, so one from a pool works. Commit or roll back before you give it back, also after an error. `bb8` hands a connection on as it is, and the next user would then work inside your transaction.

---

## Payloads must be an object or an array

For a bare string, number or `null`, `enqueue` returns an error and your transaction stays usable.

With `SET XACT_ABORT ON` it does not. SQL Server then rolls the whole transaction back, and what you write next is no longer part of one.

---

## Things to check before production

- **Keep both indexes.** Every claim names `IX_<table>_agg_id_id` and `IX_<table>_claim_ready`. If one is dropped or renamed, claims fail with error 308. The migration SQL creates them again.
- **Keep the log level of `tiberius` above `TRACE`.** At that level it logs every row it reads, payload included. A filter such as `tiberius=info` avoids it.
- **A dead relay costs an attempt.** A row that is taken over because its relay died counts one attempt. On the other databases it does not.
- **Batch size.** One claim takes at most 1,000 rows, even if `Relay::batch_size` is higher. The relay goes on with the next ones at once.
- **Text cut inside an emoji.** `LEFT()` can leave half a character behind. The store reads it as `U+FFFD` (�) and sends the event.

---

## Does it use CDC or Service Broker?

No. The Rust relay polls the outbox table. The Node.js packages can also wake up through [Service Broker or CDC](/sql-server-cdc-to-kafka), and both kinds of relay can [work on one table](/rust/with-nodejs). In that case use `@eventferry/mssql` 1.2.8 or later.

---

## Related pages

- [Rust outbox quick start](/rust/getting-started)
- [Delivery and errors](/rust/delivery-and-errors)
- [Kafka settings](/rust/kafka-settings)

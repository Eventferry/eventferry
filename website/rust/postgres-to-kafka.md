---
title: PostgreSQL to Kafka in Rust without Debezium
description: "Send events from PostgreSQL to Kafka in Rust with sqlx: transactional enqueue, SKIP LOCKED claims, LISTEN/NOTIFY wake-ups and cleanup. No Kafka Connect."
---

# PostgreSQL to Kafka in Rust

`PostgresStore` puts an event into an outbox table inside your `sqlx` transaction. A `Relay` in your own binary reads the table and publishes to Kafka or Redpanda. There is no Debezium, no Kafka Connect and no replication slot. It needs PostgreSQL 13 or later and is tested on 16.

If you have no project yet, begin with the [quick start](/rust/getting-started).

---

## Install

```toml
[dependencies]
eventferry = { version = "0.2", features = ["postgres", "kafka"] }
sqlx = { version = "0.9", default-features = false, features = ["runtime-tokio", "postgres", "tls-rustls"] }
```

---

## Create the outbox table

`create_migration_sql` returns the SQL for the table and its indexes. It is safe to run on every start:

```rust
use eventferry::BoxError;
use eventferry::postgres::create_migration_sql;

async fn migrate(pool: &sqlx::PgPool) -> Result<(), BoxError> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(create_migration_sql("orders_outbox")?))
        .execute(pool)
        .await?;
    Ok(())
}
```

If you manage your schema with a migration tool, print the string once and keep it as a migration file.

Table and channel names must match `^[a-zA-Z_][a-zA-Z0-9_]*$`. Anything else is refused before it reaches SQL. The columns are described [on the Node.js page](/postgres-to-kafka#what-the-table-looks-like), because the table is the same one.

---

## Enqueue inside your transaction

```rust
use eventferry::postgres::PostgresStore;
use eventferry::{BoxError, OutboxMessage};
use serde_json::json;

async fn place_order(pool: &sqlx::PgPool, store: &PostgresStore, id: &str) -> Result<(), BoxError> {
    let mut tx = pool.begin().await?;
    sqlx::query("INSERT INTO orders (id, total_cents) VALUES ($1, 4200)")
        .bind(id)
        .execute(&mut *tx)
        .await?;

    let mut message = OutboxMessage::new("orders", "order", id, json!({ "id": id }));
    message.headers.insert("source".into(), "checkout".into());
    let message_id = store.enqueue(&mut tx, message).await?;

    tx.commit().await?;
    println!("event {message_id} is on its way");
    Ok(())
}
```

Besides `headers`, you can set `key` (the Kafka key, if it should not be the aggregate id; keep [one key per aggregate](/rust/delivery-and-errors#when-is-the-order-kept)), `message_id` (a UUID, if you have your own) and `trace_id`.

### Diesel, SeaORM and tokio-postgres

`enqueue` takes a `sqlx::Transaction`. With another library, insert the row yourself, in the same transaction as your data. The other columns have defaults:

```sql
INSERT INTO orders_outbox (aggregate_type, aggregate_id, topic, payload)
VALUES ('order', 'order-1', 'orders', '{"id": "order-1"}');
```

The relay treats this row like any other. It still needs `sqlx` for its own connections.

---

## Run the relay

```rust
use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::postgres::PostgresStore;
use eventferry::{BoxError, Relay};

async fn relay(pool: sqlx::PgPool) -> Result<(), BoxError> {
    let store = PostgresStore::new(pool).table("orders_outbox")?;
    let publisher = KafkaPublisher::new(KafkaConfig::new(["localhost:9092"]));
    Relay::new(store, publisher)
        .dlq_topic("orders.dlq")
        .run()
        .await
}
```

| Option | Default | What it does |
| --- | --- | --- |
| `Relay::batch_size` | 100 | Rows per claim. |
| `Relay::poll_interval` | 200 ms | How long to wait when nothing is due. |
| `Relay::retry` | 5 attempts, 200 ms to 30 s | See [retries](/rust/delivery-and-errors#retries). |
| `Relay::dlq_topic` | none | Where records go that were given up. |
| `PostgresStore::table` | `outbox` | The table. A store and its relay serve one table. |
| `PostgresStore::claim_timeout` | 60 s | After this time another relay may take over a claimed row. |

### How many relays can I run?

As many as you like, on the same table. A claim uses `FOR UPDATE SKIP LOCKED`, so relays pass over rows that another one holds. It also takes only the oldest unfinished row of each aggregate, so the order inside an aggregate holds across relays and retries.

---

## React at once with LISTEN/NOTIFY

By default a new event waits for the next poll, 200 ms at most. With a trigger and a waker the relay starts as soon as the row commits:

```rust
use eventferry::kafka::{KafkaConfig, KafkaPublisher};
use eventferry::postgres::{PostgresNotifyWaker, PostgresStore, create_notify_trigger_sql};
use eventferry::{BoxError, Relay};

async fn relay(pool: sqlx::PgPool, url: &str) -> Result<(), BoxError> {
    // Arguments: the table and the channel.
    let trigger = create_notify_trigger_sql("orders_outbox", "orders_outbox")?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(trigger))
        .execute(&pool)
        .await?;

    let store = PostgresStore::new(pool).table("orders_outbox")?;
    let waker = PostgresNotifyWaker::connect(url, "orders_outbox").await?;
    let publisher = KafkaPublisher::new(KafkaConfig::new(["localhost:9092"]));
    Relay::new(store, publisher).wake_source(waker).run().await
}
```

The waker holds a connection of its own and reconnects when it drops. The relay goes on polling as a safety net, so the poll interval stays the longest delay you can see. Do not set it very high.

---

## Clean up published rows

Rows that are `done` stay in the table until you delete them. Nothing does that for you, so call `purge_done` from a task of your own:

```rust
use std::time::Duration;

use eventferry::postgres::PostgresStore;

async fn clean_up(store: PostgresStore) {
    loop {
        // Older than a day, 1,000 rows per statement, no limit on the total.
        let day = Duration::from_secs(24 * 3600);
        match store.purge_done(day, 1_000, None).await {
            Ok(deleted) => println!("deleted {deleted} published events"),
            Err(error) => eprintln!("cleanup failed, next try in an hour: {error}"),
        }
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}
```

On a busy table, `create_retention_index_sql` gives you an index that makes this faster. Rows that are `dead` are never deleted.

---

## Related pages

- [Delivery and errors](/rust/delivery-and-errors): what to expect in an outage.
- [Rust and Node.js on one table](/rust/with-nodejs).
- [PostgreSQL to Kafka from Node.js](/postgres-to-kafka), which can also stream from the WAL.

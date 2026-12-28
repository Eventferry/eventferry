---
title: At-least-once delivery and retries in Rust
description: "What the eventferry crate guarantees: at-least-once delivery, order per aggregate, retries with backoff, dead-letter topics, and how to deduplicate in Rust."
---

# Delivery, retries and dead letters in Rust

An event whose transaction committed is published **at least once**, unless the relay has to give it up: after five failed attempts, or at once if Kafka refuses it for good. Set a [dead-letter topic](#dead-letter-topic), so that you do not lose sight of those. The events of one aggregate are published in order. A crash, a timeout or a lost acknowledgement can send a message twice, so your consumers have to drop duplicates.

This page says what happens when something goes wrong. Read it before you go to production.

---

## Deduplicate by message-id

Every message carries these headers:

| Header | Value |
| --- | --- |
| `message-id` | The UUID of the event. The same on every repeat. |
| `aggregate-type`, `aggregate-id` | What the event is about. |
| `content-type` | `application/json`, unless you use a serializer of your own. |
| `trace-id` | Only if the event has one. |

Your own headers come on top. The key is the aggregate id, unless you set `key`. The value is the payload as JSON.

The crate has no consumer. Bring your own, such as `StreamConsumer` of `rdkafka`. The safest way to drop duplicates is to store the id in the same transaction as the work:

```rust
/// Returns false if this message was handled before.
async fn handle_once(pool: &sqlx::PgPool, message_id: &str) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let inserted = sqlx::query(
        "INSERT INTO handled_messages (message_id) VALUES ($1::uuid) ON CONFLICT DO NOTHING",
    )
    .bind(message_id)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if inserted == 0 {
        return Ok(false);
    }
    // ... do the work with `&mut *tx` ...
    tx.commit().await?;
    Ok(true)
}
```

`message_id` needs a primary key or a unique index for `ON CONFLICT` to work.

---

## When is the order kept?

The relay claims only the oldest unfinished event of each aggregate. A later one waits until the earlier one is published or given up. This holds across any number of relays.

Three things can still break it:

- **More partitions.** Kafka picks the partition from the key and the number of partitions. If a topic grows, new events of an aggregate can go to another partition than the old ones.
- **A `key` of your own.** Events of one aggregate that have different keys go to different partitions. Keep one key per aggregate.
- **An event that was given up.** It no longer holds up its aggregate, so later events go out. If you put it back afterwards, it arrives after them.

---

## Retries

A failed record is tried again with exponential backoff and full jitter: 5 attempts, starting at 200 ms, at most 30 seconds apart. Change it with `Relay::retry`:

```rust
use std::time::Duration;

use eventferry::RetryConfig;

fn patient() -> RetryConfig {
    RetryConfig {
        max_attempts: 20,
        max: Duration::from_secs(60),
        ..RetryConfig::default()
    }
}
```

What the relay does depends on the kind of error:

| `PublishErrorKind` | Meaning | What happens |
| --- | --- | --- |
| `Retriable` | A passing problem, such as a timeout or a missing topic. | Tried again until the attempts are used up. |
| `Quota` | Kafka asks you to slow down. | The same, with five times the delay. |
| `Backpressure` | The local queue is full. | Tried again after 1 second. Counts no attempt. |
| `Fatal` | The client may not do this. | Given up at once. |
| `Poison` | Kafka refuses this record, for example because it is too large. | Given up at once. |
| `Fenced` | Another producer has taken over the `transactional_id`. | Put back without counting an attempt. The relay ends with the error. |

---

## Dead-letter topic

Set one with `Relay::dlq_topic("orders.dlq")`. A record that is given up is copied there with headers that say why, and its row is marked `dead` **once Kafka has accepted the copy**. Without a dead-letter topic the row is marked `dead` right away.

- **Create the topic yourself.** If it is missing, the copy fails. The row then stays in the outbox and is tried again every 30 seconds, with no limit, and later events of its aggregate wait. [`ensure_topics`](/rust/kafka-settings#create-topics-at-the-start) creates it for you.
- **Give it a larger `max.message.bytes`.** The copy carries the same payload and more headers, so a limit that refused the record would refuse the copy too.
- **One kind of row gets no copy.** If Rust [cannot decode the JSON](/rust/with-nodejs#where-rust-differs) of a row, the relay marks it `dead` right away.

---

## What happens in a Kafka outage?

Each attempt fails after 20 seconds, or up to 40 with a `transactional_id`, and there are five by default. So records begin to run out of attempts after about two minutes, or up to four.

With a dead-letter topic they stay in the outbox while Kafka is away, because the copy cannot be sent either. They go out once Kafka is back. If it comes back at the moment the copies are waiting, some land on the dead-letter topic instead, and their rows become `dead`. Nothing is lost, but expect a few copies there after an outage.

Without a dead-letter topic, the rows become `dead`. Set one, or raise `max_attempts`.

---

## Put dead rows back

No relay touches a `dead` row again. After you have fixed the cause, make the rows due with SQL:

```sql
UPDATE orders_outbox
   SET status = 0, attempts = 0, next_retry_at = NULL
 WHERE status = 4;
```

Narrow it down if you can, for example by `created_at`. A record that Kafka refuses for a reason of its own only ends up `dead` again.

---

## A slow publish can send twice

A claim lasts 60 seconds. If one publish takes longer, another relay may take the same rows and send them again. With the default settings and a healthy producer, one publish takes at most 40 seconds, or 80 with a `transactional_id`. The section "Time limits" of [`KafkaConfig`](https://docs.rs/eventferry/latest/eventferry/kafka/struct.KafkaConfig.html) has all the numbers.

If you raise the timeouts of the producer, raise `claim_timeout` on the store as well. Set the same value on every relay of the table.

---

## See what the relay does

The relay logs through [`tracing`](https://docs.rs/tracing), never with the payload. For metrics, implement `RelayHooks`. Every method is optional:

```rust
use eventferry::{OutboxRecord, PublishError, RelayHooks};

struct Metrics;

impl RelayHooks for Metrics {
    fn on_published(&self, _record: &OutboxRecord) {
        // count a success
    }
    fn on_failed(&self, _record: &OutboxRecord, _error: &PublishError, _will_retry: bool) {
        // count a failure
    }
    fn on_dead(&self, _record: &OutboxRecord, _error: &PublishError) {
        // raise an alert
    }
}
```

`on_dead` is not called for a row whose JSON cannot be decoded. The relay only logs that one. To catch every case, also count the rows with `status = 4`.

Hooks run inside the relay's loop. One that blocks holds the relay up, and one that panics ends it.

For distributed tracing, `trace_injector` on the store takes a closure that adds headers such as `traceparent` to every event. The publisher opens a `tracing` span named `publish` for each batch, with OpenTelemetry fields.

---

## Related pages

- [Kafka settings](/rust/kafka-settings)
- [Rust and Node.js on one table](/rust/with-nodejs)
- [Dead-letter queues](/dead-letter-queue) and [consuming events](/consuming-events) for Node.js

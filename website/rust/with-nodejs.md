---
title: One outbox table for Rust and Node.js
description: "Run a Rust relay and a Node.js relay on the same outbox table: what they share, which versions fit together, and how to move from one to the other."
---

# One outbox table for Rust and Node.js

The Rust crate `eventferry` and the [`@eventferry/*` packages](/packages) for Node.js are interchangeable on one table. A Node.js service can write the events and a Rust process can publish them, or the other way round. You can also run relays of both kinds side by side.

---

## What they share

| Part | Rust and Node.js |
| --- | --- |
| **Table** | The same SQL, character for character, and the same status codes. |
| **Claims** | Only the oldest unfinished row of each aggregate. A claim lasts 60 seconds. |
| **Kafka message** | The same key, value bytes, headers and partition. |
| **Retries** | 5 attempts, from 200 ms up to 30 s, with full jitter. |
| **Dead letters** | The same headers, with the exceptions [below](#where-rust-differs). |

A row that failed under one relay can be finished by the other. It keeps its attempt count and its place in the aggregate.

---

## Is this tested?

Yes. The [cross-tests](https://github.com/Eventferry/rustferry/tree/main/interop) of the Rust repository run the crate next to the published npm packages on PostgreSQL, MySQL, MariaDB, SQL Server and Redpanda, on every change. They compare the SQL, the rows and the Kafka messages. They also let both relays empty one table at once and check that nothing is lost, sent twice or out of order.

---

## Which versions fit together?

| Database | npm package | Why |
| --- | --- | --- |
| PostgreSQL | `@eventferry/postgres`, current version | |
| MySQL, MariaDB | `@eventferry/mysql` 3.5.1 or later | Older versions can claim two events of one aggregate at once, which breaks their order. |
| SQL Server | `@eventferry/mssql` 1.2.8 or later | A claim of an older version waits for every open transaction that has written an event. |

If you use a `transactional_id`, also use `@eventferry/core` 3.5.0 and `@eventferry/kafka` 3.6.0 or later, and give every instance its own id, whatever its language. Older versions mark records as `dead` when another producer takes their id.

---

## Move a relay from Node.js to Rust

You do not have to stop anything:

1. Start the Rust relay on the same table and the same topics. From now on both relays share the work.
2. Watch the Rust relay's logs and your consumers.
3. Stop the Node.js relay with `relay.stop()`. Its batch finishes first.

Your producers can stay in Node.js. To go back, do the same in the other direction.

Before you start, compare the settings: the table name, the dead-letter topic, the retry limits and the [partitioner](/rust/kafka-settings#defaults). The default partitioners match. The kafkajs option `partitioner: "legacy"` does not, and one aggregate could then land on two partitions.

One case is different: the [WAL](/postgres-to-kafka) and [binlog](/mysql-binlog-to-kafka) streaming relays of the Node.js packages. A streaming relay publishes the new rows itself, and the Rust relay would claim the same rows and send them a second time. Stop the streaming relay before you start the Rust one.

---

## Where Rust differs

These differences are deliberate:

- **Large integers.** Rust keeps every digit up to `u64`. JavaScript rounds integers above 2<sup>53</sup>, so the same row can reach Kafka differently.
- **`dlq-error-class`** holds the name of the Rust error, for example `MessageSizeTooLarge`.
- **`dlq-error-stack`** is never sent, because Rust errors carry no stack.
- **The order of the headers** is not the same. Do not rely on it.
- **JSON that Rust cannot decode.** Nesting deeper than 128 levels, numbers such as `1e400` and half an emoji written as an escape (`"\ud83d"`). The Rust relay logs such a row and marks it `dead` without a copy on the dead-letter topic. The Node.js relay sends it.

The [README of the crate](https://github.com/Eventferry/rustferry#where-the-rust-version-differs) has the full list.

---

## Which one should I use?

Use the one that fits the service that writes the events. The Node.js packages have more: [log streaming](/postgres-to-kafka), [Schema Registry](/schema-registry), [AWS MSK IAM](/aws-msk-iam) and [NestJS](/packages). The Rust crate gives you the relay without a Node.js runtime, for example next to services that are already written in Rust.

---

## Related pages

- [Transactional outbox in Rust](/rust/)
- [Transactional outbox in Node.js](/transactional-outbox-nodejs)
- [Delivery and errors](/rust/delivery-and-errors)

---
layout: home
title: "eventferry: transactional outbox for Node.js and Rust"
titleTemplate: false
description: "eventferry is a transactional outbox library for Node.js, TypeScript and Rust. It relays events from PostgreSQL, MySQL or SQL Server to Kafka or Redpanda."

hero:
  name: eventferry
  text: Transactional outbox for Node.js & Rust
  tagline: Write your data and your events in one database transaction. eventferry ferries the events to Kafka or Redpanda, at least once, in per-aggregate order, with retries and dead-lettering.
  image:
    src: /logo.svg
    alt: eventferry logo
    width: 64
    height: 64
  actions:
    - theme: brand
      text: Start with Node.js
      link: /getting-started
    - theme: brand
      text: Start with Rust
      link: /rust/getting-started
    - theme: alt
      text: How the outbox works
      link: /transactional-outbox-nodejs
    - theme: alt
      text: View on GitHub
      link: https://github.com/Eventferry/eventferry

features:
  - title: Atomic
    details: Your data and its event commit together, or not at all. No lost events, no phantom events.
  - title: Three databases, one contract
    details: PostgreSQL, MySQL / MariaDB and SQL Server, all behind the same OutboxStore interface.
    link: /packages
    linkText: Packages
  - title: Strict per-aggregate ordering
    details: Events for the same entity are published in order, even with many polling relays and retries.
    link: /delivery-guarantees
    linkText: Delivery guarantees
  - title: Retries and dead-lettering
    details: Fixed, linear or exponential backoff with jitter, a typed errorKind taxonomy, and dead-letter routing for poison messages.
    link: /dead-letter-queue
    linkText: Dead-letter queues
  - title: Low-latency modes
    details: Postgres LISTEN/NOTIFY in both languages. In Node.js also WAL and binlog streaming, and Service Broker and CDC wakers for SQL Server.
    link: /postgres-to-kafka
    linkText: PostgreSQL to Kafka
  - title: Two languages, one table
    details: The npm packages and the Rust crate use the same table and send the same Kafka messages, so both can work side by side.
    link: /rust/with-nodejs
    linkText: Rust and Node.js together
---

## What is eventferry?

eventferry implements the [transactional outbox pattern](/transactional-outbox-nodejs) so you don't have to hand-roll it.

Publishing to Kafka straight from your request handler has a gap. If the process crashes between `COMMIT` and `producer.send()`, the event is lost. If you publish first and the transaction rolls back, you've announced something that never happened. This is the **dual-write problem**.

With eventferry you write the event into an **outbox table in the same transaction** as your business data. A background **relay** then claims those rows and publishes them to the broker. The database is the source of truth: an event exists if and only if its transaction committed.

```bash
# PostgreSQL
npm i @eventferry/core @eventferry/postgres @eventferry/kafka pg kafkajs

# MySQL / MariaDB
npm i @eventferry/core @eventferry/mysql @eventferry/kafka mysql2 kafkajs

# SQL Server (on-prem, Azure SQL Database or Managed Instance)
npm i @eventferry/core @eventferry/mssql @eventferry/kafka mssql kafkajs

# Rust, with the feature postgres, mysql or mssql
cargo add eventferry --features postgres,kafka
```

## Pick your path

### Node.js and TypeScript

- **New to the pattern?** Start with [Transactional outbox in Node.js](/transactional-outbox-nodejs), then [Getting started](/getting-started).
- **PostgreSQL:** [PostgreSQL to Kafka without Debezium](/postgres-to-kafka): polling, `LISTEN/NOTIFY` and WAL streaming.
- **MySQL / MariaDB:** [MySQL binlog to Kafka in Node.js](/mysql-binlog-to-kafka).
- **SQL Server / Azure SQL:** [SQL Server CDC to Kafka in Node.js](/sql-server-cdc-to-kafka).
- **Questions?** The [FAQ](/faq) covers exactly-once delivery, Redpanda, managed services and more.

### Rust

- **New to the pattern?** Start with [Transactional outbox in Rust](/rust/), then the [quick start](/rust/getting-started).
- **Databases:** [PostgreSQL](/rust/postgres-to-kafka), [MySQL and MariaDB](/rust/mysql-to-kafka), [SQL Server](/rust/sql-server-to-kafka).
- **Before production:** [delivery and errors](/rust/delivery-and-errors) and [Kafka settings](/rust/kafka-settings).

### Both

- **Comparing options?** [eventferry vs Debezium vs other outbox libraries](/eventferry-vs-debezium).
- **Two languages, one table?** [Rust and Node.js together](/rust/with-nodejs).

eventferry is MIT-licensed. The Node.js packages are on [npm](https://www.npmjs.com/search?q=%40eventferry) ([source](https://github.com/Eventferry/eventferry)), the Rust crate is on [crates.io](https://crates.io/crates/eventferry) ([source](https://github.com/Eventferry/rustferry)).

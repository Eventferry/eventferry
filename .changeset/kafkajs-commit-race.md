---
"@eventferry/kafka": patch
---

A transaction that fails while it commits no longer breaks the kafkajs driver. When another instance took the `transactionalId` during a commit, Kafka could answer `UNKNOWN` (-1). The records were dead-lettered as `fatal`, and kafkajs stayed stuck in the open transaction, so every later batch threw and its rows stayed `processing`. `UNKNOWN` is now `retriable`, and the driver opens a new producer when a transaction cannot be aborted (unless the producer was fenced).

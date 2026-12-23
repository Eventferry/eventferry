---
"@eventferry/kafka": patch
---

`OUT_OF_ORDER_SEQUENCE_NUMBER` (45) and `UNKNOWN_PRODUCER_ID` (59) on the kafkajs driver are `retriable` instead of `fenced`. The producer lost its sequence state, not its identity, so the records are healthy: they follow the normal retry policy instead of being dead-lettered at once. kafkajs never recovers from these errors by itself, so the driver opens a new producer before the next send. They no longer fire `onProducerFenced` or `autoRecoverFromFence`.

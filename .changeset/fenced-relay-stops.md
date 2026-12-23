---
"@eventferry/core": minor
"@eventferry/kafka": minor
"@eventferry/postgres": minor
"@eventferry/mysql": minor
---

**A relay whose Kafka producer is fenced now stops itself, and tells you through its error log and `hooks.onError`. Handle it there: `start()` resolved long ago, so nothing else shows that the relay is down.**

Before, a fence (`errorKind: "fenced"`: another instance took the `transactionalId`, or the broker timed out the transaction) was treated like a broken record. The relay kept polling and moved every healthy row it claimed to `dead` or the DLQ. Now:

- **No rows are lost.** Fenced records go back to the outbox without a counted attempt, for whichever instance owns the id now. `PostgresStreamingRelay` leaves the commit unacknowledged, so the next relay on the slot streams it again.
- **The relay stops.** It logs `relay stopped: producer fenced` at error level, calls `hooks.onError` with the new `ProducerFencedError` (`cause` is the broker's error) and disconnects. This covers `Relay`, `PostgresStreamingRelay`, `MysqlBinlogRelay` and everything built on them.

What to change:

- Exit the process in `onError` when you get a `ProducerFencedError`, so your supervisor starts a fresh relay. To restart in place, `await relay.stop()` and then `relay.start()`.
- Give every instance its own `transactionalId`. A single instance can set `autoRecoverFromFence: true`, which reconnects once before the relay gives up.
- If you watched `onDead` or the DLQ for fences, watch `onError` instead.
- `relay.tick()` rejects with `ProducerFencedError` after it has put the records back.

Tested with the kafkajs driver against Kafka and Redpanda. The confluent driver reports the same `fenced` kind, but the takeover has not been tested with it.

`stop()` calls that overlap now share one teardown, so awaiting `stop()` in a shutdown handler is safe while the relay is stopping itself.

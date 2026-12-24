---
"@eventferry/mysql": patch
---

**Two rows of the same aggregate can no longer be in flight at once, and the store no longer deadlocks with your transactions.**

- **Ordering.** When two events of one aggregate were committed while a claim was scanning, `claimBatch` could claim the second one without seeing the first, in one batch or on two relays. Both MySQL and MariaDB were affected, more often with a long backlog or with `READ COMMITTED` as the server default. The claim now checks the head of each aggregate again after it has locked the rows.
- **Deadlocks.** Under the default `REPEATABLE READ`, claims locked index gaps, so relays and transactions that call `enqueue` could fail with `ER_LOCK_DEADLOCK`. The claim now runs in `READ COMMITTED`, for that one transaction only.
- **`markDone` and `purgeDone`.** `markDone` could lock a whole small table, and `purgeDone` locked every row and gap it scanned; both deadlocked with claims. They now lock only the rows they change, through the primary key on `id`.

**Check before you upgrade:** a server that writes a binary log with `binlog_format=STATEMENT` now rejects the claim with error 1665. `ROW` (the MySQL default) and `MIXED` (the MariaDB default) work. The table does not change, and old and new relays can share it, but the ordering fix only covers rows claimed by upgraded relays.

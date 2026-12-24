---
"@eventferry/mysql": patch
---

**Two rows of the same aggregate can no longer be in flight at once, and the store no longer deadlocks with your transactions.**

- **Ordering.** When two events of one aggregate were committed while a claim was scanning, `claimBatch` could claim the second one without seeing the first, in one batch or on two relays. Both MySQL and MariaDB were affected, more often with a long backlog or with `READ COMMITTED` as the server default. The claim now reads the due rows without locks and then locks only those, by primary key.
- **Deadlocks.** The old claim locked everything it scanned, including the gaps where new rows go. Relays and transactions that call `enqueue` could fail with `ER_LOCK_DEADLOCK`.
- **MariaDB with `innodb_snapshot_isolation=ON`**, the default in MariaDB 11.8: claims often failed with error 1020, "Record has changed since last read". They no longer do.
- **`markDone` and `purgeDone`.** `markDone` could lock a whole small table, and `purgeDone` locked every row and gap it scanned; both deadlocked with claims. They now lock only the rows they change. `purgeDone` deletes at most 999 rows per statement, also when `batchSize` is higher.

The table does not change, and old and new relays can share it. The fixes only cover upgraded relays, so upgrade all of them. On MySQL, claims can be slower than before when thousands of rows wait behind a failed one and several relays run, because every relay now reads past those rows on its own.

---
"@eventferry/mssql": patch
---

**One open business transaction no longer stops every relay on SQL Server.**

When a transaction had enqueued an event and stayed open, and another transaction committed a later event for the same aggregate, `claimBatch` returned nothing until the first transaction ended. Events of unrelated aggregates waited as well. Now only the aggregate of the open transaction waits.

`claimBatch` first looks for due rows without waiting for locks, then claims only those rows and checks the order again with locks. The order within an aggregate stays the same.

- **The index `IX_<table>_agg_id_id` is now required.** `createMigrationSql` has always created it, so most tables have it. If yours does not, for example because you wrote the table by hand or renamed it, `claimBatch` fails with SQL Server error 308. Run `createMigrationSql` for the table once to add the index.
- **Many relays on few aggregates.** With 8 relays on 30 aggregates a single claim takes longer than before (median about 60 ms instead of 40 ms in our test). The number of published events stays the same.

The table does not change, and old and new relays can share it. Until every relay is upgraded, an old one can still stall, and the rows it has locked wait with it.

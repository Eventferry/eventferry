---
"@eventferry/mysql": patch
---

`MysqlStore.enqueue` now binds its values server-side with a prepared statement (`execute()`) when the transaction handle provides one, as mysql2 `Pool` and `PoolConnection` do. Before, it used `query()`, which escapes values on the client. That escaping is wrong if the server runs with `NO_BACKSLASH_ESCAPES` and the installed mysql2 does not track that mode, which made the insert injectable. `MysqlQueryable` gains an optional `execute` method. Custom queryables without one keep working through `query()`.

---
"@eventferry/mysql": patch
---

**Claims on MySQL no longer slow down behind a blocked backlog or in a table with a long history.**

`claimBatch` used to check every due row on its own for an earlier unfinished row of the same aggregate. It now reads the oldest pending rows as one group and checks each aggregate once. What it claims, and in which order, stays the same.

- **Rows that wait behind a failed one.** With 2,000 such rows, 8 relays on MySQL now claim about 6 times as many rows, and a single relay twice as many. This also removes the slowdown that came with 3.5.1.
- **A long published history.** When a few aggregates had many published rows, MySQL could read the whole table once per due row, and one claim could take seconds. Now it takes milliseconds.
- **MariaDB** gains with several relays behind a blocked backlog. A claim itself takes 1 to 5 ms longer there, so a relay under constant full load claims 10 to 20 percent fewer rows.

The table does not change, and old and new relays can share it.

import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Pool } from "mysql2/promise";
import { MysqlStore, createMigrationSql } from "@eventferry/mysql";
import { newMariadbPool, newMysqlPool, uniqueName } from "./helpers.js";

const RUN_MS = 4_000;
// Both stay under mysql2's default of 10 connections per pool.
const WRITERS = 8;
const RELAYS = 8;
const AGGREGATES_PER_WRITER = 20;
const PURGE_AFTER_MS = 50;
const EVENTS_IN_A_ROW = 2; // back to back on one aggregate, like "created" then "paid"

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** One aggregate whose failed head retries tomorrow, so its successors stay blocked. */
async function seedBlockedRows(pool: Pool, table: string, count: number): Promise<void> {
  const rows = Array.from({ length: count }, (_, i) => [
    randomUUID(), "order", "blocked", "orders.created", "{}", "{}", i === 0 ? 3 : 0,
  ]);
  await pool.query(
    `INSERT INTO \`${table}\`
       (message_id, aggregate_type, aggregate_id, topic, payload, headers, status) VALUES ?`,
    [rows],
  );
  await pool.query(
    `UPDATE \`${table}\` SET next_retry_at = DATE_ADD(NOW(3), INTERVAL 1 DAY) WHERE status = 3`,
  );
}

/**
 * The conformance kit commits every event before the relays start. These two
 * defects only show while transactions commit during the claim's scan:
 *   - the claim takes a row whose earlier sibling it could not see yet;
 *   - gap locks of the store's own statements deadlock with the inserts, and
 *     with each other. A purge keeps the table small, which is the hard case:
 *     the optimizer then prefers full scans, and those lock every row.
 */
describe.each([
  { engine: "MySQL 8", makePool: newMysqlPool },
  { engine: "MariaDB 10.11", makePool: newMariadbPool },
])("MysqlStore claims while writers commit, on $engine", ({ makePool }) => {
  let writerPool: Pool;
  let relayPool: Pool;
  beforeAll(() => {
    writerPool = makePool();
    relayPool = makePool();
  });
  afterAll(async () => {
    await Promise.all([writerPool.end(), relayPool.end()]);
  });

  it.each([
    // Blocked rows make every scan long, so commits land inside it: ordering.
    { name: "2000 blocked rows", backlog: 2_000, purge: false },
    // Claims, acks and purges meet the inserts on a small table: deadlocks.
    { name: "a running purgeDone", backlog: 0, purge: true },
  ])("keeps one row per aggregate in flight and never throws, with $name", async ({ backlog, purge }) => {
    const table = uniqueName("outbox_race");
    await writerPool.query(createMigrationSql(table));
    if (backlog > 0) await seedBlockedRows(writerPool, table, backlog);

    const deadline = Date.now() + RUN_MS;
    const inFlight = new Map<string, string>(); // aggregate id -> row id
    const overlaps: string[] = [];
    const errors: string[] = [];
    let written = 0;
    let acked = 0;

    // Each writer owns its aggregates, so id order is commit order per aggregate.
    const writer = async (w: number): Promise<void> => {
      const store = new MysqlStore({ pool: writerPool, table });
      const conn = await writerPool.getConnection();
      try {
        for (let n = 0; Date.now() < deadline; n += 1) {
          try {
            await conn.beginTransaction();
            await store.enqueue(conn, {
              topic: "orders.created",
              aggregateType: "order",
              aggregateId: `w${w}-${Math.floor(n / EVENTS_IN_A_ROW) % AGGREGATES_PER_WRITER}`,
              payload: { n },
            });
            await conn.commit();
            written += 1;
          } catch (err) {
            errors.push(`enqueue: ${String(err)}`);
            await conn.rollback();
          }
        }
      } finally {
        conn.release();
      }
    };

    const relay = async (): Promise<void> => {
      const store = new MysqlStore({ pool: relayPool, table });
      while (Date.now() < deadline) {
        try {
          const batch = await store.claimBatch(50);
          for (const r of batch) {
            const other = inFlight.get(r.aggregateId);
            if (other) overlaps.push(`${r.aggregateId}: row ${r.id} claimed while ${other} is in flight`);
            inFlight.set(r.aggregateId, r.id);
          }
          await sleep(2); // "publish"
          // Leave the list before acking: once markDone commits, the successor is fair game.
          for (const r of batch) inFlight.delete(r.aggregateId);
          await store.markDone(batch.map((r) => r.id));
          acked += batch.length;
        } catch (err) {
          errors.push(`relay: ${String(err)}`);
        }
      }
    };

    const purger = async (): Promise<void> => {
      const store = new MysqlStore({ pool: relayPool, table });
      while (Date.now() < deadline) {
        try {
          await store.purgeDone({ olderThanMs: PURGE_AFTER_MS });
        } catch (err) {
          errors.push(`purge: ${String(err)}`);
        }
        await sleep(2);
      }
    };

    await Promise.all([
      ...Array.from({ length: WRITERS }, (_, w) => writer(w)),
      ...Array.from({ length: RELAYS }, () => relay()),
      ...(purge ? [purger()] : []),
    ]);

    expect({
      overlaps: overlaps.length,
      errors: errors.length,
      samples: [...overlaps.slice(0, 3), ...errors.slice(0, 3)],
    }).toEqual({ overlaps: 0, errors: 0, samples: [] });
    // Guard against an idle run that would pass without testing anything.
    expect(written).toBeGreaterThan(100);
    expect(acked).toBeGreaterThan(100);
  });
});

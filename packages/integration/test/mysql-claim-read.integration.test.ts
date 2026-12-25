import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Pool, RowDataPacket } from "mysql2/promise";
import { MysqlStore, createMigrationSql } from "@eventferry/mysql";
import { newMariadbPool, newMysqlPool, uniqueName } from "./helpers.js";

const BATCH = 100;
// Fixed dates: mysql2 sends a JS Date in local time, but the server compares in its own.
const PAST = "2000-01-01";
const FUTURE = "2100-01-01";

interface Row {
  aggregate: string;
  status: number;
  nextRetryAt?: string;
  claimedAt?: string;
}

async function insert(pool: Pool, table: string, rows: Row[]): Promise<void> {
  await pool.query(
    `INSERT INTO \`${table}\`
       (message_id, aggregate_type, aggregate_id, topic, payload, headers,
        status, next_retry_at, claimed_at) VALUES ?`,
    [
      rows.map((r) => [
        randomUUID(), "order", r.aggregate, "orders.created", "{}", "{}",
        r.status, r.nextRetryAt ?? null, r.claimedAt ?? null,
      ]),
    ],
  );
}

/** The definition of a claimable row, checked for every row: simple, and slow. */
async function dueHeads(pool: Pool, table: string, failedOnly: boolean): Promise<Set<string>> {
  const [rows] = await pool.query<RowDataPacket[]>(
    `SELECT o.id
       FROM \`${table}\` o
      WHERE (${failedOnly ? "" : "o.status = 0 OR"}
             (o.status = 3 AND (o.next_retry_at IS NULL OR o.next_retry_at <= NOW(3)))
          OR (o.status = 1 AND o.claimed_at <= DATE_SUB(NOW(3), INTERVAL 1 MINUTE)))
        AND NOT EXISTS (
            SELECT 1 FROM \`${table}\` earlier
             WHERE earlier.aggregate_id = o.aggregate_id
               AND earlier.id < o.id AND earlier.status IN (0, 1, 3))`,
  );
  return new Set(rows.map((r) => String(r.id)));
}

/** Repeatable pseudo-random numbers in [0, 1), so that a failure can be replayed. */
function randomSequence(seed: number): () => number {
  let state = seed;
  return () => (state = (state * 48_271) % 2_147_483_647) / 2_147_483_647;
}

/**
 * Four aggregates own most rows, so the first pending rows hold too few heads
 * for a batch and the claim has to look further. The statuses are random, so
 * failed and in-flight rows also turn up behind pending ones.
 */
function mixedBacklog(seed: number): Row[] {
  const random = randomSequence(seed);
  return Array.from({ length: 6_000 }, (_, i) => {
    const busy = i < 5_000 && random() < 0.97;
    const aggregate = busy ? `busy-${Math.floor(random() * 4)}` : `order-${Math.floor(random() * 700)}`;
    const dice = random();
    if (dice < 0.9) return { aggregate, status: 0 };
    if (dice < 0.93) return { aggregate, status: 2 };
    if (dice < 0.94) return { aggregate, status: 4 };
    const at = random() < 0.5 ? PAST : FUTURE;
    return dice < 0.98
      ? { aggregate, status: 3, nextRetryAt: at }
      : { aggregate, status: 1, claimedAt: at };
  });
}

describe.each([
  { engine: "MySQL 8", makePool: newMysqlPool },
  { engine: "MariaDB 10.11", makePool: newMariadbPool },
])("MysqlStore finds the due rows, on $engine", ({ makePool }) => {
  let pool: Pool;
  beforeAll(() => {
    pool = makePool();
  });
  afterAll(() => pool.end());

  async function newTable(rows: Row[]): Promise<string> {
    const table = uniqueName("outbox_read");
    await pool.query(createMigrationSql(table));
    // Production tables grow faster than their statistics follow. Freeze them,
    // so the optimizer plans for an empty table unless a test says otherwise.
    await pool.query(`ALTER TABLE \`${table}\` STATS_PERSISTENT = 1, STATS_AUTO_RECALC = 0`);
    await insert(pool, table, rows);
    return table;
  }

  it.each([
    { claimFailedOnly: false, seed: 1 },
    { claimFailedOnly: false, seed: 2 },
    { claimFailedOnly: true, seed: 3 },
  ])(
    "fills every batch with due heads and nothing else (claimFailedOnly=$claimFailedOnly, seed $seed)",
    async ({ claimFailedOnly, seed }) => {
      const table = await newTable(mixedBacklog(seed));
      await pool.query(`ANALYZE TABLE \`${table}\``);
      const store = new MysqlStore({ pool, table, claimFailedOnly });

      // Enough rounds to pass the busy aggregates; the last ones have one row each.
      for (let round = 0; round < 12; round += 1) {
        const heads = await dueHeads(pool, table, claimFailedOnly);
        const claimed = (await store.claimBatch(BATCH)).map((r) => r.id);
        expect(claimed.filter((id) => !heads.has(id))).toEqual([]);
        expect(new Set(claimed).size).toBe(Math.min(BATCH, heads.size));
        await store.markDone(claimed);
      }
    },
  );

  it("fills a batch from behind thousands of blocked aggregates", async () => {
    // More than ten rounds of twice the batch, which is where a claim gives up.
    const blocked = Array.from({ length: 2_500 }, (_, i) => `blocked-${i}`);
    const table = await newTable([
      ...blocked.map((aggregate) => ({ aggregate, status: 3, nextRetryAt: FUTURE })),
      ...blocked.map((aggregate) => ({ aggregate, status: 0 })),
      ...Array.from({ length: BATCH }, (_, i) => ({ aggregate: `free-${i}`, status: 0 })),
    ]);

    const claimed = await new MysqlStore({ pool, table }).claimBatch(BATCH);
    expect(claimed.map((r) => r.aggregateId)).toEqual(
      Array.from({ length: BATCH }, (_, i) => `free-${i}`),
    );
  });

  it.each([
    {
      name: "2000 fresh rows that the statistics do not know yet",
      rows: Array.from({ length: 2_000 }, (_, i) => ({ aggregate: `order-${i}`, status: 0 })),
      analyze: false,
      claims: BATCH,
    },
    {
      name: "20 aggregates with 20000 published rows",
      rows: Array.from({ length: 20_200 }, (_, i) => ({
        aggregate: `order-${i % 20}`,
        status: i < 20_000 ? 2 : 0,
      })),
      analyze: true,
      claims: 20,
    },
  ])("does not read the table once per due row, with $name", async ({ rows, analyze, claims }) => {
    const table = await newTable(rows);
    if (analyze) await pool.query(`ANALYZE TABLE \`${table}\``);

    // One connection for everything, because the counters belong to the session.
    const conn = await pool.getConnection();
    try {
      const borrowed = {
        query: (sql: string, values?: unknown[]) => conn.query(sql, values),
        beginTransaction: () => conn.beginTransaction(),
        commit: () => conn.commit(),
        rollback: () => conn.rollback(),
        release: () => {},
      };
      const store = new MysqlStore({
        pool: { query: borrowed.query, getConnection: async () => borrowed },
        table,
      });
      const rowsRead = async (): Promise<number> => {
        const [counters] = await conn.query<RowDataPacket[]>(
          "SHOW SESSION STATUS LIKE 'Handler_read%'",
        );
        return counters.reduce((sum, c) => sum + Number(c.Value), 0);
      };

      const before = await rowsRead();
      const claimed = await store.claimBatch(BATCH);
      const read = (await rowsRead()) - before;

      expect(claimed).toHaveLength(claims);
      expect(read).toBeLessThan(25_000);
    } finally {
      conn.release();
    }
  });
});

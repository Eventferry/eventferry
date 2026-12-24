import { describe, expect, it } from "vitest";
import {
  MysqlStore,
  type MysqlConnection,
  type MysqlPool,
  type MysqlQueryable,
} from "../src/store.js";
import {
  createMigrationSql,
  createRetentionIndexSql,
} from "../src/migrations.js";

type Responder = (sql: string, values?: unknown[]) => unknown;

const NULL_ROWS: unknown[] = [];

class FakeQ implements MysqlQueryable {
  calls: { sql: string; values?: unknown[] }[] = [];
  protected responder: Responder;

  constructor(responder: Responder = () => NULL_ROWS) {
    this.responder = responder;
  }

  async query(sql: string, values?: unknown[]): Promise<[unknown, unknown]> {
    this.calls.push({ sql, values });
    return [this.responder(sql, values), undefined];
  }
}

class FakeConnection extends FakeQ implements MysqlConnection {
  events: string[] = [];
  released = false;
  override async query(sql: string, values?: unknown[]): Promise<[unknown, unknown]> {
    if (/^SET TRANSACTION/.test(sql)) this.events.push(sql);
    return super.query(sql, values);
  }
  async beginTransaction() {
    this.events.push("begin");
  }
  async commit() {
    this.events.push("commit");
  }
  async rollback() {
    this.events.push("rollback");
  }
  release() {
    this.released = true;
  }
}

class FakePool extends FakeQ implements MysqlPool {
  readonly connection: FakeConnection;
  constructor(opts: { connectionResponder?: Responder; poolResponder?: Responder } = {}) {
    super(opts.poolResponder);
    this.connection = new FakeConnection(opts.connectionResponder);
  }
  async getConnection(): Promise<MysqlConnection> {
    return this.connection;
  }
}

describe("MysqlStore.enqueue", () => {
  it("inserts with the caller-supplied transaction (not the pool)", async () => {
    const tx = new FakeQ();
    const pool = new FakePool();
    const store = new MysqlStore({ pool });

    await store.enqueue(tx, {
      topic: "orders.created",
      aggregateType: "order",
      aggregateId: "o-1",
      payload: { total: 99 },
    });

    expect(tx.calls).toHaveLength(1);
    expect(pool.calls).toHaveLength(0); // never touched the pool directly
    expect(tx.calls[0]?.sql).toContain("INSERT INTO `outbox`");
    expect(tx.calls[0]?.values?.[1]).toBe("order"); // aggregate_type
    expect(tx.calls[0]?.values?.[3]).toBe("orders.created"); // topic
  });

  it("serializes payload and headers to JSON strings", async () => {
    const tx = new FakeQ();
    const store = new MysqlStore({ pool: new FakePool() });
    await store.enqueue(tx, {
      topic: "t",
      aggregateType: "a",
      aggregateId: "1",
      payload: { nested: { k: 1 } },
      headers: { source: "svc" },
    });
    expect(tx.calls[0]?.values?.[5]).toBe('{"nested":{"k":1}}');
    expect(tx.calls[0]?.values?.[6]).toBe('{"source":"svc"}');
  });

  it("generates a uuid v4 message_id when none is supplied", async () => {
    const tx = new FakeQ();
    const store = new MysqlStore({ pool: new FakePool() });
    const id = await store.enqueue(tx, {
      topic: "t",
      aggregateType: "a",
      aggregateId: "1",
      payload: {},
    });
    expect(id).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
    );
    expect(tx.calls[0]?.values?.[0]).toBe(id);
  });

  it("uses the caller-supplied message_id verbatim when given", async () => {
    const tx = new FakeQ();
    const store = new MysqlStore({ pool: new FakePool() });
    const id = await store.enqueue(tx, {
      messageId: "11111111-1111-4111-8111-111111111111",
      topic: "t",
      aggregateType: "a",
      aggregateId: "1",
      payload: {},
    });
    expect(id).toBe("11111111-1111-4111-8111-111111111111");
    expect(tx.calls[0]?.values?.[0]).toBe(id);
  });

  it("captures trace context via the tracing hook when supplied", async () => {
    const tx = new FakeQ();
    const store = new MysqlStore({
      pool: new FakePool(),
      tracing: {
        inject(carrier) {
          carrier["traceparent"] = "00-aaaa-bbbb-01";
        },
      },
    });
    await store.enqueue(tx, {
      topic: "t",
      aggregateType: "a",
      aggregateId: "1",
      payload: {},
    });
    const headersJson = tx.calls[0]?.values?.[6] as string;
    expect(JSON.parse(headersJson)).toEqual({ traceparent: "00-aaaa-bbbb-01" });
  });

  it("does not mutate the caller's headers object", async () => {
    const tx = new FakeQ();
    const callerHeaders = { source: "svc" };
    const store = new MysqlStore({
      pool: new FakePool(),
      tracing: {
        inject(carrier) {
          carrier["traceparent"] = "00-x-y-01";
        },
      },
    });
    await store.enqueue(tx, {
      topic: "t",
      aggregateType: "a",
      aggregateId: "1",
      payload: {},
      headers: callerHeaders,
    });
    expect(callerHeaders).toEqual({ source: "svc" }); // unchanged
  });

  it("honors a custom table name (quoted with backticks)", async () => {
    const tx = new FakeQ();
    const store = new MysqlStore({ pool: new FakePool(), table: "my_outbox" });
    await store.enqueue(tx, {
      topic: "t",
      aggregateType: "a",
      aggregateId: "1",
      payload: {},
    });
    expect(tx.calls[0]?.sql).toContain("INSERT INTO `my_outbox`");
  });

  it("binds server-side via execute() when the queryable has it", async () => {
    const tx = new FakeExecQ();
    const store = new MysqlStore({ pool: new FakePool() });
    await store.enqueue(tx, {
      messageId: "11111111-1111-4111-8111-111111111111",
      topic: "t'; DROP TABLE outbox; --",
      aggregateType: "a",
      aggregateId: "1",
      key: "k",
      payload: { p: 1 },
      headers: { h: "v" },
      traceId: "tr",
    });
    expect(tx.calls).toHaveLength(0);
    expect(tx.executeCalls).toHaveLength(1);
    expect(tx.executeCalls[0]?.sql).toContain("INSERT INTO `outbox`");
    expect(tx.executeCalls[0]?.values).toEqual([
      "11111111-1111-4111-8111-111111111111",
      "a",
      "1",
      "t'; DROP TABLE outbox; --",
      "k",
      '{"p":1}',
      '{"h":"v"}',
      "tr",
    ]);
  });

  it("never passes undefined to execute() (mysql2 rejects it)", async () => {
    const tx = new FakeExecQ();
    const store = new MysqlStore({ pool: new FakePool() });
    await store.enqueue(tx, {
      topic: "t",
      aggregateType: "a",
      aggregateId: "1",
      payload: undefined,
    });
    const values = tx.executeCalls[0]?.values ?? [];
    expect(values).not.toContain(undefined);
    expect(values[4]).toBeNull(); // key
    expect(values[5]).toBeNull(); // payload: JSON.stringify(undefined)
    expect(values[7]).toBeNull(); // trace_id
  });

  it("falls back to query() when the queryable has no execute()", async () => {
    const tx = new FakeQ();
    const store = new MysqlStore({ pool: new FakePool() });
    await store.enqueue(tx, {
      topic: "t",
      aggregateType: "a",
      aggregateId: "1",
      payload: {},
    });
    expect(tx.calls).toHaveLength(1);
    expect(tx.calls[0]?.sql).toContain("INSERT INTO `outbox`");
  });
});

class FakeExecQ extends FakeQ {
  executeCalls: { sql: string; values?: unknown[] }[] = [];
  async execute(sql: string, values?: unknown[]): Promise<[unknown, unknown]> {
    this.executeCalls.push({ sql, values });
    return [this.responder(sql, values), undefined];
  }
}

describe("MysqlStore constructor", () => {
  it("rejects an unsafe table identifier", () => {
    expect(
      () =>
        new MysqlStore({
          pool: new FakePool(),
          table: "outbox; DROP TABLE users;--",
        }),
    ).toThrow(/Invalid identifier/);
  });
});

describe("MysqlStore.claimBatch", () => {
  const READ_COMMITTED = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED";
  const sampleRow = {
    id: 7,
    message_id: "m7",
    aggregate_type: "order",
    aggregate_id: "o-7",
    topic: "orders",
    key: null,
    payload: { a: 1 },
    headers: { h: "1" },
    trace_id: "trace-1",
    status: 1,
    attempts: 0,
    next_retry_at: null,
    created_at: new Date("2026-01-01"),
    processed_at: null,
  };

  function claimResponder(due: Array<{ id: number }>, rows: unknown[]): Responder {
    return (sql) => {
      if (/FOR UPDATE SKIP LOCKED/.test(sql)) return due;
      if (/^\s*SELECT[\s\S]*message_id/i.test(sql)) return rows;
      if (/^\s*UPDATE\s/i.test(sql)) return { affectedRows: rows.length };
      return NULL_ROWS;
    };
  }

  function lockingSelect(pool: FakePool) {
    return pool.connection.calls.find((c) => /FOR UPDATE SKIP LOCKED/.test(c.sql));
  }

  it("reads payload and headers as JSON text, so they are parsed exactly once", async () => {
    const textRow = {
      ...sampleRow,
      payload: JSON.stringify('{"a":1}'), // a payload that is itself a JSON string
      headers: '{"h":"1"}',
    };
    const pool = new FakePool({
      connectionResponder: claimResponder([{ id: 7 }], [textRow]),
    });
    const store = new MysqlStore({ pool });

    const [record] = await store.claimBatch(10);

    const select = pool.connection.calls.find((c) => /message_id/.test(c.sql));
    expect(select?.sql).toMatch(/CAST\(o\.payload AS CHAR\) AS payload/);
    expect(select?.sql).toMatch(/CAST\(o\.headers AS CHAR\) AS headers/);
    expect(record?.payload).toBe('{"a":1}');
    expect(record?.headers).toEqual({ h: "1" });
  });

  it("uses FOR UPDATE SKIP LOCKED with the head-of-aggregate guard", async () => {
    const pool = new FakePool({
      connectionResponder: claimResponder([{ id: 7 }], [sampleRow]),
    });
    const store = new MysqlStore({ pool });
    const out = await store.claimBatch(10);

    expect(out).toHaveLength(1);
    expect(out[0]?.id).toBe("7");
    expect(out[0]?.aggregateId).toBe("o-7");

    const sql = lockingSelect(pool)?.sql;
    expect(sql).toMatch(/NOT EXISTS/);
    expect(sql).toMatch(/earlier\.aggregate_id = o\.aggregate_id/);
    expect(sql).toMatch(/earlier\.status IN \(0, 1, 3\)/);
  });

  it("checks the head again after locking, and claims only the rows that pass", async () => {
    const pool = new FakePool({
      // Rows 7 and 8 were locked, but 8 turned out to have an unfinished sibling.
      connectionResponder: claimResponder([{ id: 7 }, { id: 8 }], [{ ...sampleRow, status: 0 }]),
    });
    const out = await new MysqlStore({ pool }).claimBatch(10);

    const [, , secondLook, update] = pool.connection.calls;
    expect(secondLook?.sql).toMatch(/NOT EXISTS/);
    expect(secondLook?.sql).not.toMatch(/FOR UPDATE/);
    expect(secondLook?.values).toEqual([[7, 8]]);
    expect(update?.sql).toMatch(/^UPDATE/);
    expect(update?.values).toEqual([[7]]);
    expect(out.map((r) => [r.id, r.status])).toEqual([["7", "processing"]]);
  });

  it("claims nothing (and skips the UPDATE) when no locked row passes the second check", async () => {
    const pool = new FakePool({ connectionResponder: claimResponder([{ id: 8 }], []) });
    expect(await new MysqlStore({ pool }).claimBatch(10)).toEqual([]);
    expect(pool.connection.calls.some((c) => /^\s*UPDATE/.test(c.sql))).toBe(false);
    expect(pool.connection.events).toEqual([READ_COMMITTED, "begin", "commit"]);
    expect(pool.connection.released).toBe(true);
  });

  it("opens a READ COMMITTED transaction, commits on success, and releases the connection", async () => {
    const pool = new FakePool({
      connectionResponder: claimResponder([{ id: 7 }], [sampleRow]),
    });
    const store = new MysqlStore({ pool });
    await store.claimBatch(10);

    expect(pool.connection.events).toEqual([READ_COMMITTED, "begin", "commit"]);
    expect(pool.connection.released).toBe(true);
  });

  it("rolls back and releases the connection when a step throws", async () => {
    const pool = new FakePool({
      connectionResponder: (sql) => {
        if (/^\s*UPDATE\s/i.test(sql)) throw new Error("boom");
        return claimResponder([{ id: 7 }], [sampleRow])(sql);
      },
    });
    const store = new MysqlStore({ pool });
    await expect(store.claimBatch(10)).rejects.toThrow(/boom/);
    expect(pool.connection.events).toEqual([READ_COMMITTED, "begin", "rollback"]);
    expect(pool.connection.released).toBe(true);
  });

  it("returns an empty array (and skips UPDATE) when no rows are due", async () => {
    const pool = new FakePool({
      connectionResponder: claimResponder([], []),
    });
    const store = new MysqlStore({ pool });
    const out = await store.claimBatch(10);

    expect(out).toEqual([]);
    // SET TRANSACTION and the locking SELECT; no second look, no UPDATE.
    expect(pool.connection.calls).toHaveLength(2);
    expect(pool.connection.events).toEqual([READ_COMMITTED, "begin", "commit"]);
  });

  it("excludes pending(0) rows when claimFailedOnly is set", async () => {
    const pool = new FakePool({
      connectionResponder: claimResponder([], []),
    });
    const store = new MysqlStore({ pool, claimFailedOnly: true });
    await store.claimBatch(10);

    const first = lockingSelect(pool)?.sql;
    // The pendingClause `o.status = 0 OR ` must not appear when claimFailedOnly.
    expect(first).not.toMatch(/o\.status = 0 OR/);
    // The failed(3) branch must still be there.
    expect(first).toMatch(/o\.status = 3/);
  });

  it("passes batchSize as the LIMIT parameter", async () => {
    const pool = new FakePool({
      connectionResponder: claimResponder([], []),
    });
    const store = new MysqlStore({ pool });
    await store.claimBatch(42);

    const values = lockingSelect(pool)?.values;
    expect(values?.[1]).toBe(42); // [reaperCutoff, batchSize]
  });
});

describe("MysqlStore.markDone", () => {
  it("is a no-op when given an empty list", async () => {
    const pool = new FakePool();
    const store = new MysqlStore({ pool });
    await store.markDone([]);
    expect(pool.calls).toHaveLength(0);
  });

  it("flips status to done(2) and stamps processed_at", async () => {
    const pool = new FakePool({ poolResponder: () => ({ affectedRows: 2 }) });
    const store = new MysqlStore({ pool });
    await store.markDone(["1", "2"]);
    const call = pool.calls[0];
    // Without the hint a small table is scanned, which locks every row in it.
    expect(call?.sql).toMatch(/UPDATE `outbox` FORCE INDEX \(PRIMARY\)/);
    expect(call?.sql).toMatch(/status = 2/);
    expect(call?.sql).toMatch(/processed_at = NOW\(3\)/);
    expect(call?.values?.[0]).toEqual(["1", "2"]);
  });
});

describe("MysqlStore.markFailed", () => {
  it("increments attempts and sets next_retry_at + status", async () => {
    const pool = new FakePool({ poolResponder: () => ({ affectedRows: 1 }) });
    const store = new MysqlStore({ pool });
    const retryAt = new Date(Date.now() + 5_000);
    await store.markFailed("42", retryAt, "failed");

    const call = pool.calls[0];
    expect(call?.sql).toMatch(/attempts = attempts \+ 1/);
    // next_retry_at is computed server-side from a delay, so the Node and
    // MySQL session time zones cannot drift apart.
    expect(call?.sql).toMatch(/next_retry_at = DATE_ADD\(NOW\(3\), INTERVAL \? MICROSECOND\)/);
    const [code, delayUs, id] = call?.values ?? [];
    expect(code).toBe(3); // 3 = failed
    expect(delayUs).toBeGreaterThan(4_000_000);
    expect(delayUs).toBeLessThanOrEqual(5_000_000);
    expect(id).toBe("42");
  });

  it("uses dead(4) when status='dead'", async () => {
    const pool = new FakePool({ poolResponder: () => ({ affectedRows: 1 }) });
    const store = new MysqlStore({ pool });
    await store.markFailed("42", null, "dead");
    expect(pool.calls[0]?.sql).toMatch(/next_retry_at = NULL/);
    expect(pool.calls[0]?.values).toEqual([4, "42"]);
  });

  it("only touches rows still pending or in flight, never a finished row", async () => {
    const pool = new FakePool({ poolResponder: () => ({ affectedRows: 0 }) });
    const store = new MysqlStore({ pool });
    await store.markFailed("42", null, "failed");
    await store.requeue("42", new Date());
    expect(pool.calls[0]?.sql).toMatch(/status IN \(0, 1\)/);
    expect(pool.calls[1]?.sql).toMatch(/status IN \(0, 1\)/);
  });

  it("requeue puts the row back to failed without bumping attempts", async () => {
    const pool = new FakePool({ poolResponder: () => ({ affectedRows: 1 }) });
    const store = new MysqlStore({ pool });
    const retryAt = new Date(Date.now() + 1_000);
    await store.requeue("42", retryAt);

    const call = pool.calls[0];
    // Status code 3 = failed; SQL must NOT touch attempts
    expect(call?.sql).toMatch(/status = 3/);
    expect(call?.sql).not.toMatch(/attempts/);
    // Resets claimed_at so the reaper doesn't race
    expect(call?.sql).toMatch(/claimed_at = NULL/);
    expect(call?.sql).toMatch(/DATE_ADD\(NOW\(3\), INTERVAL \? MICROSECOND\)/);
    expect(call?.values?.[1]).toBe("42");
  });
});

describe("MysqlStore.purgeDone", () => {
  /** Answers the id SELECT and the DELETE for a table with `count` purgeable rows. */
  function purgeResponder(count: number): Responder {
    let remaining = count;
    return (sql, values) => {
      if (/^\s*SELECT/.test(sql)) {
        return Array.from({ length: Math.min(values?.[1] as number, remaining) }, (_, i) => ({ id: i }));
      }
      const deleted = (values?.[0] as unknown[]).length;
      remaining -= deleted;
      return { affectedRows: deleted };
    };
  }

  it("loops in batchSize chunks until a short batch comes back", async () => {
    const pool = new FakePool({ poolResponder: purgeResponder(2500) });
    const store = new MysqlStore({ pool });
    const total = await store.purgeDone({ olderThanMs: 1000, batchSize: 1000 });
    expect(total).toBe(2500);
    // 1000 + 1000 + 500 = three iterations (SELECT + DELETE), the last being the short batch.
    expect(pool.calls).toHaveLength(6);
  });

  it("respects maxRows as an upper bound", async () => {
    const pool = new FakePool({ poolResponder: purgeResponder(10_000) });
    const store = new MysqlStore({ pool });
    const total = await store.purgeDone({
      olderThanMs: 1000,
      batchSize: 1000,
      maxRows: 1500,
    });
    // After the second batch, total=2000 which is >= maxRows(1500), so we stop.
    expect(total).toBe(2000);
  });

  it("reads done ids without locks, then deletes them by primary key", async () => {
    const pool = new FakePool({ poolResponder: purgeResponder(2) });
    const store = new MysqlStore({ pool });
    await store.purgeDone({ olderThanMs: 1000, batchSize: 100 });
    const [select, del] = pool.calls;
    expect(select?.sql).toMatch(/status = 2/);
    expect(select?.sql).toMatch(/ORDER BY id\s+LIMIT \?/);
    expect(select?.sql).not.toMatch(/FOR UPDATE/);
    expect(del?.sql).toMatch(/^DELETE o FROM `outbox` o FORCE INDEX \(PRIMARY\)/);
    expect(del?.sql).toMatch(/o\.status = 2/);
    expect(del?.values).toEqual([[0, 1]]);
  });

  it("sends no DELETE when nothing is old enough", async () => {
    const pool = new FakePool({ poolResponder: purgeResponder(0) });
    expect(await new MysqlStore({ pool }).purgeDone({ olderThanMs: 1000 })).toBe(0);
    expect(pool.calls).toHaveLength(1);
  });
});

describe("createMigrationSql", () => {
  it("uses InnoDB, utf8mb4, DATETIME(3), and JSON columns", () => {
    const sql = createMigrationSql();
    expect(sql).toContain("CREATE TABLE IF NOT EXISTS `outbox`");
    expect(sql).toContain("ENGINE=InnoDB");
    expect(sql).toContain("DEFAULT CHARSET=utf8mb4");
    expect(sql).toContain("payload         JSON NOT NULL");
    expect(sql).toContain("created_at      DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)");
  });

  it("emits the three indexes (ready, agg_order, uq message_id)", () => {
    const sql = createMigrationSql();
    expect(sql).toContain("UNIQUE KEY uq_outbox_message_id (message_id)");
    expect(sql).toContain("KEY idx_outbox_ready (status, id)");
    expect(sql).toContain("KEY idx_outbox_agg_order (aggregate_id, id)");
  });

  it("interpolates a custom table name into all identifiers", () => {
    const sql = createMigrationSql("events_outbox");
    expect(sql).toContain("CREATE TABLE IF NOT EXISTS `events_outbox`");
    expect(sql).toContain("uq_events_outbox_message_id");
    expect(sql).toContain("idx_events_outbox_ready");
    expect(sql).toContain("idx_events_outbox_agg_order");
  });

  it("rejects an unsafe table identifier", () => {
    expect(() => createMigrationSql("foo; DROP TABLE x;")).toThrow(/Invalid identifier/);
  });
});

describe("createRetentionIndexSql", () => {
  it("creates an index over processed_at on the right table", () => {
    expect(createRetentionIndexSql()).toBe(
      "CREATE INDEX idx_outbox_done_processed ON `outbox` (processed_at);",
    );
  });
});

import { randomUUID } from "node:crypto";
import type {
  OutboxMessageInput,
  OutboxRecord,
  OutboxStore,
  Tracing,
} from "@eventferry/core";
import { OUTBOX_STATUS_CODE } from "@eventferry/core";
import { assertIdent } from "./ident.js";
import { rowToRecord, type OutboxRow } from "./row.js";

/**
 * Minimal mysql2/promise query surface — satisfied by both `Pool` and
 * `PoolConnection`, so `enqueue` can run inside a caller-supplied transaction.
 * `query` returns the canonical `[rows, fields]` tuple shape of the driver.
 */
export interface MysqlQueryable {
  query(sql: string, values?: unknown[]): Promise<[unknown, unknown]>;
  /**
   * Optional prepared-statement path (mysql2 `Pool`/`PoolConnection` have it).
   * When present, `enqueue` binds values server-side through it instead of
   * `query`, whose client-side escaping is wrong under `NO_BACKSLASH_ESCAPES`.
   * Values are typed narrowly so mysql2's own `execute` signature stays assignable.
   */
  execute?(sql: string, values?: (string | null)[]): Promise<[unknown, unknown]>;
}

/**
 * Minimal mysql2/promise PoolConnection surface used by {@link MysqlStore.claimBatch}
 * for its internal `BEGIN ... SELECT FOR UPDATE SKIP LOCKED ... UPDATE ... COMMIT`
 * dance — MySQL has no `RETURNING`, so we cannot fold the claim into a single
 * statement the way the Postgres adapter does.
 */
export interface MysqlConnection extends MysqlQueryable {
  beginTransaction(): Promise<void>;
  commit(): Promise<void>;
  rollback(): Promise<void>;
  release(): void;
}

/**
 * Minimal mysql2/promise Pool surface — `query` for stateless ops and
 * `getConnection` for the transactional claim path.
 */
export interface MysqlPool extends MysqlQueryable {
  getConnection(): Promise<MysqlConnection>;
}

export interface MysqlStoreOptions {
  /** A connected mysql2/promise Pool used by the relay for claim/ack queries. */
  pool: MysqlPool;
  /** Outbox table name. Default "outbox". */
  table?: string;
  /**
   * Visibility timeout (ms) after which a row stuck in `processing` is
   * reclaimable by any relay. Guards against permanently-orphaned rows when
   * a relay crashes between claiming and acking. MUST be comfortably larger
   * than the worst-case publish latency, otherwise a slow-but-alive relay's
   * in-flight rows get reclaimed and re-published (a duplicate). Default 60s.
   */
  claimTimeoutMs?: number;
  /**
   * When true, `claimBatch` never claims `pending`(0) rows — only `failed`(3)
   * (retry due) and timed-out `processing`(1). Reserved for future streaming
   * relay modes that own the pending path. Default false.
   */
  claimFailedOnly?: boolean;
  /**
   * Optional trace-context propagator. When set, `enqueue` captures the active
   * W3C trace context into the row's headers, so it rides along to the published
   * message and the consumer can continue the trace. See {@link Tracing}.
   */
  tracing?: Tracing;
}

export interface PurgeDoneOptions {
  /** Delete `done` rows whose processed_at is older than this (milliseconds). */
  olderThanMs: number;
  /** Rows deleted per batch, at most 999 (also the default). */
  batchSize?: number;
  /** Optional cap on the total rows deleted in this call. */
  maxRows?: number;
}

const DEFAULT_CLAIM_TIMEOUT_MS = 60_000;
/** How often one claim reads past heads that other relays took before it returns empty. */
const MAX_CLAIM_ROUNDS = 10;
/**
 * Longest id list in a locking statement. MariaDB turns an IN list of 1000 or
 * more into a join, and that may scan the table and lock every row.
 */
const MAX_IDS = 999;
/** How many times more pending rows a claim looks at when the first ones hold too few heads. */
const WINDOW_GROWTH = 4;
const PROCESSING = OUTBOX_STATUS_CODE.processing;
const DONE = OUTBOX_STATUS_CODE.done;

export class MysqlStore implements OutboxStore {
  private readonly pool: MysqlPool;
  private readonly table: string;
  private readonly claimTimeoutMs: number;
  private readonly claimFailedOnly: boolean;
  private readonly tracing: Tracing | null;

  constructor(opts: MysqlStoreOptions) {
    this.pool = opts.pool;
    this.table = assertIdent(opts.table ?? "outbox");
    this.claimTimeoutMs = opts.claimTimeoutMs ?? DEFAULT_CLAIM_TIMEOUT_MS;
    this.claimFailedOnly = opts.claimFailedOnly ?? false;
    this.tracing = opts.tracing ?? null;
  }

  /**
   * Insert a message into the outbox. MUST be called with the same
   * transaction (`tx`) that persists the business state, so the event
   * and the state commit atomically.
   *
   * @returns the generated (or caller-supplied) message id.
   */
  async enqueue(
    tx: MysqlQueryable,
    msg: OutboxMessageInput & { traceId?: string },
  ): Promise<string> {
    // Copy (never mutate the caller's object) and let tracing capture the
    // active W3C context into the headers, so it rides along to the broker.
    const headers = { ...(msg.headers ?? {}) };
    this.tracing?.inject(headers);

    // MySQL has no UUID-generating default; mint client-side. crypto.randomUUID
    // is RFC 4122 v4 and available in Node 18+ (our minimum engine).
    const messageId = msg.messageId ?? randomUUID();

    const sql = `
      INSERT INTO \`${this.table}\`
        (message_id, aggregate_type, aggregate_id, topic, \`key\`, payload, headers, trace_id, status)
      VALUES
        (?, ?, ?, ?, ?, ?, ?, ?, 0)
    `;
    const values = [
      messageId,
      msg.aggregateType,
      msg.aggregateId,
      msg.topic,
      msg.key,
      JSON.stringify(msg.payload),
      JSON.stringify(headers),
      msg.traceId,
      // query() writes undefined as NULL but execute() throws on it; keep NULL.
    ].map((v) => v ?? null);
    // Prefer server-side binding: query() interpolates on the client, and that
    // escaping is unsafe if the server runs with NO_BACKSLASH_ESCAPES.
    await (tx.execute ? tx.execute(sql, values) : tx.query(sql, values));
    return messageId;
  }

  /**
   * Claim up to `batchSize` due rows. Claimed rows are flipped to
   * status=processing(1) and stamped with claimed_at. Concurrent relays never
   * claim the same row and never wait for each other.
   *
   * MySQL has no `RETURNING`, and one locking SELECT over the due rows is not
   * safe, so a claim takes three steps:
   *
   *   1. SELECT the due heads of the aggregates, without locks. One statement
   *      reads one snapshot, so it never returns two rows of one aggregate.
   *      See {@link readDueHeads}.
   *   2. SELECT those rows by primary key FOR UPDATE SKIP LOCKED, checking again
   *      that they are due: another relay may have been faster. A head stays one
   *      until it is done or dead, as long as the rows of an aggregate commit in
   *      id order, so that needs no second check.
   *   3. UPDATE the locked rows by primary key, then COMMIT.
   *
   * Relays that read at the same time get the same heads. Step 1 therefore
   * reads twice the batch, and if all of them are taken it reads the next ones.
   *
   * Do not fold step 1 into step 2. A locking SELECT that scans for due rows
   *   - sees rows newer than the snapshot of its own NOT EXISTS, and so claims
   *     two rows of one aggregate;
   *   - locks the gaps it scans under REPEATABLE READ, which deadlocks with
   *     concurrent `enqueue` inserts;
   *   - deadlocks on MariaDB with a claim that moves its rows in (status, id);
   *   - fails with ER_CHECKREAD under MariaDB's `innodb_snapshot_isolation`.
   *
   * Strict per-aggregate ordering is enforced by only claiming a row when it
   * is the *head* of its aggregate — i.e. no earlier row (lower id) for the
   * same aggregate_id is still unfinished (pending/processing/failed). This
   * guarantees:
   *   - at most one in-flight row per aggregate at any time (across relays),
   *   - a failed row blocks its successors until it is done or dead,
   *   - within a single batch every aggregate appears at most once, so the
   *     broker can never observe two same-key messages out of order.
   *
   * A row stuck in `processing` longer than claimTimeoutMs is treated as due
   * again (its owning relay is presumed dead), which keeps a crash between
   * claim and ack from orphaning messages.
   *
   * ENGINE FLOOR: requires `SELECT ... FOR UPDATE SKIP LOCKED` —
   * MySQL 8.0.1+ or MariaDB 10.6+. On older engines, the documented
   * `UPDATE ... ORDER BY id LIMIT n` + claim-token fallback in the package
   * README is the supported workaround (one-time `claim_token` column
   * addition + a custom claim path). Throughput trades for engine support.
   */
  async claimBatch(batchSize: number): Promise<OutboxRecord[]> {
    const passed = new Set<OutboxRow["id"]>();
    for (let round = 0; round < MAX_CLAIM_ROUNDS; round += 1) {
      const heads = await this.readDueHeads(batchSize, passed);
      if (heads.length === 0) return [];
      const claimed = await this.claimRows(heads, batchSize);
      if (claimed.length > 0) return claimed;
      for (const id of heads) passed.add(id);
    }
    return [];
  }

  /** SQL condition for a row `o` that may be claimed now. Binds the claim timeout in microseconds. */
  private isDue(): string {
    const due = [...(this.claimFailedOnly ? [] : ["o.status = 0"]), ...RETRY_IS_DUE];
    return `(${due.map((condition) => `(${condition})`).join(" OR ")})`;
  }

  /**
   * Ids of due rows with no earlier unfinished row of their aggregate, minus
   * `passed`: up to twice the batch, and at least a batch if there are that many.
   *
   * The obvious query checks every due row with NOT EXISTS. That is one index
   * lookup per row that waits behind a failed one, and MySQL reads the whole
   * table for each due row when its statistics are stale or when aggregates
   * have a long published history. So only due retries, normally one per
   * aggregate at most, are checked that way, one status at a time: with both
   * in one condition, MariaDB may scan the table by id to find them.
   *
   * Pending rows are read as a window, the first ones by id, together with the
   * failed and in-flight rows before them in the same aggregates. The first row
   * of each group is the head, and it is due if it is a pending one. A NULL id
   * in the result says that more pending rows follow. If the window held too few
   * heads, because a few aggregates own most of its rows, a larger one is read.
   */
  private async readDueHeads(
    batchSize: number,
    passed: ReadonlySet<OutboxRow["id"]>,
  ): Promise<Array<OutboxRow["id"]>> {
    const limit = Math.min(batchSize * 2, MAX_IDS);
    const wanted = limit + passed.size;
    const retryHeads = RETRY_IS_DUE.map(
      (due) => `(
        SELECT o.id
          FROM \`${this.table}\` o
         WHERE ${due}
           AND NOT EXISTS (
               SELECT 1
                 FROM \`${this.table}\` earlier
                WHERE earlier.aggregate_id = o.aggregate_id
                  AND earlier.id < o.id
                  AND earlier.status IN (0, 1, 3)
           )
         ORDER BY o.id
         LIMIT ?
      )`,
    ).join(" UNION ALL ");
    const retryValues = [wanted, this.claimTimeoutMs * 1000, wanted];

    for (let window = wanted; ; window *= WINDOW_GROWTH) {
      const [rows] = this.claimFailedOnly
        ? await this.pool.query(`${retryHeads} ORDER BY id LIMIT ?`, [...retryValues, wanted])
        : await this.pool.query(
            `WITH pending AS (
               SELECT id, aggregate_id FROM \`${this.table}\` WHERE status = 0 ORDER BY id LIMIT ?
             )
             SELECT MIN(unfinished.id) AS id
               FROM (
                 SELECT id, aggregate_id, id AS pending_id FROM pending
                 UNION ALL
                 SELECT blocker.id, blocker.aggregate_id, NULL
                   FROM (
                     SELECT aggregate_id, MIN(id) AS first_id FROM pending GROUP BY aggregate_id
                   ) waiting
                   JOIN \`${this.table}\` blocker
                     ON blocker.aggregate_id = waiting.aggregate_id
                    AND blocker.id < waiting.first_id
                    AND blocker.status IN (1, 3)
               ) unfinished
              GROUP BY unfinished.aggregate_id
             HAVING MIN(unfinished.id) = MIN(unfinished.pending_id)
             UNION ALL
             ${retryHeads}
             UNION ALL
             (SELECT NULL FROM \`${this.table}\` WHERE status = 0 ORDER BY id LIMIT 1 OFFSET ?)
             ORDER BY id
             LIMIT ?`,
            [window, ...retryValues, window, wanted + 1],
          );
      const ids = (rows as Array<{ id: OutboxRow["id"] | null }>).map((r) => r.id);
      const heads = ids
        .filter((id): id is OutboxRow["id"] => id !== null && !passed.has(id))
        .slice(0, limit);
      if (heads.length >= Math.min(batchSize, limit) || !ids.includes(null)) return heads;
    }
  }

  /** Lock and flip up to `limit` of `ids` that no other relay holds and that are still due. */
  private async claimRows(ids: Array<OutboxRow["id"]>, limit: number): Promise<OutboxRecord[]> {
    const conn = await this.pool.getConnection();
    try {
      await conn.beginTransaction();

      // JSON columns are read as text: mysql2 auto-parses MySQL 8 JSON but
      // not MariaDB's LONGTEXT alias, and rowToRecord must parse exactly once.
      const [locked] = await conn.query(
        `SELECT o.id, o.message_id, o.aggregate_type, o.aggregate_id, o.topic, o.\`key\`,
                CAST(o.payload AS CHAR) AS payload, CAST(o.headers AS CHAR) AS headers,
                o.trace_id, o.status, o.attempts, o.next_retry_at,
                o.created_at, o.processed_at
           FROM \`${this.table}\` o FORCE INDEX (PRIMARY)
          WHERE o.id IN (?)
            AND ${this.isDue()}
          ORDER BY o.id
          LIMIT ?
          FOR UPDATE SKIP LOCKED`,
        [ids, this.claimTimeoutMs * 1000, limit],
      );
      const rows = locked as OutboxRow[];

      if (rows.length > 0) {
        await conn.query(
          `UPDATE \`${this.table}\` FORCE INDEX (PRIMARY) SET status = ${PROCESSING}, claimed_at = NOW(3) WHERE id IN (?)`,
          [rows.map((r) => r.id)],
        );
      }

      await conn.commit();
      return rows.map((r) => rowToRecord({ ...r, status: PROCESSING }));
    } catch (err) {
      try {
        await conn.rollback();
      } catch {
        // Connection may already be dead; let the original error surface.
      }
      throw err;
    } finally {
      conn.release();
    }
  }

  async markDone(recordIds: string[]): Promise<void> {
    if (recordIds.length === 0) return;
    // On a small table the optimizer prefers a full scan, which locks every row
    // and gap under REPEATABLE READ and deadlocks with claims. The hint keeps
    // the locks to the rows named here.
    await this.pool.query(
      `UPDATE \`${this.table}\` FORCE INDEX (PRIMARY) SET status = ${DONE}, processed_at = NOW(3) WHERE id IN (?)`,
      [recordIds],
    );
  }

  async markFailed(
    recordId: string,
    nextRetryAt: Date | null,
    status: "failed" | "dead",
  ): Promise<void> {
    const code = OUTBOX_STATUS_CODE[status];
    const retry = retryAtSql(nextRetryAt);
    await this.pool.query(
      `UPDATE \`${this.table}\`
          SET status = ?,
              attempts = attempts + 1,
              next_retry_at = ${retry.sql}
        WHERE id = ? AND status IN (${LIVE_STATUSES})`,
      [code, ...retry.values, recordId],
    );
  }

  /**
   * Re-queue a record to `failed` with the given `retryAt` **without
   * bumping attempts** — used by the relay for backpressure handling.
   * Also clears `claimed_at` so the reaper does not race the row.
   */
  async requeue(recordId: string, retryAt: Date): Promise<void> {
    const failed = OUTBOX_STATUS_CODE.failed;
    const retry = retryAtSql(retryAt);
    await this.pool.query(
      `UPDATE \`${this.table}\`
          SET status = ${failed},
              claimed_at = NULL,
              next_retry_at = ${retry.sql}
        WHERE id = ? AND status IN (${LIVE_STATUSES})`,
      [...retry.values, recordId],
    );
  }

  /**
   * Delete `done` rows whose `processed_at` is older than `olderThanMs`, in
   * batches (to avoid long locks / table bloat). Returns the total deleted.
   * Run periodically (e.g. from a cron) — there is no built-in scheduler.
   * Note: only `done`(2) rows are purged; `dead` rows are left in place for
   * post-mortem.
   */
  async purgeDone(opts: PurgeDoneOptions): Promise<number> {
    const batchSize = Math.min(opts.batchSize ?? MAX_IDS, MAX_IDS);
    let total = 0;
    for (;;) {
      // Same TZ-safety as claimBatch: compute the cutoff server-side via
      // INTERVAL so the comparison never drifts vs the host's local time.
      //
      // Read the ids without locks, then delete by primary key. One ranged
      // DELETE would lock rows and gaps that claims and markDone need, and
      // deadlock with them. A done row never changes again, so the ids stay valid.
      const [rows] = await this.pool.query(
        `SELECT id
           FROM \`${this.table}\`
          WHERE status = ${DONE}
            AND processed_at IS NOT NULL
            AND processed_at < DATE_SUB(NOW(3), INTERVAL ? MICROSECOND)
          ORDER BY id
          LIMIT ?`,
        [opts.olderThanMs * 1000, batchSize],
      );
      const ids = (rows as Array<Pick<OutboxRow, "id">>).map((r) => r.id);
      if (ids.length === 0) break;

      const [result] = await this.pool.query(
        `DELETE o FROM \`${this.table}\` o FORCE INDEX (PRIMARY) WHERE o.id IN (?) AND o.status = ${DONE}`,
        [ids],
      );
      const deleted = (result as { affectedRows?: number }).affectedRows ?? 0;
      total += deleted;
      if (deleted < batchSize) break;
      if (opts.maxRows !== undefined && total >= opts.maxRows) break;
    }
    return total;
  }
}

/**
 * Conditions for a row `o` whose retry is due, and for one whose relay is
 * presumed dead. The second binds the claim timeout in microseconds.
 *
 * The reaper window cutoff is computed SERVER-SIDE
 * (`DATE_SUB(NOW(3), INTERVAL ? MICROSECOND)`). Sending a JS Date as a
 * bound value goes through mysql2's local-time serialiser, while NOW(3)
 * returns the connection's clock; the two can drift by the host's TZ
 * offset and the reaper fires (or fails to fire) at the wrong instant.
 * Server-side INTERVAL sidesteps that entirely.
 */
const RETRY_IS_DUE = [
  "o.status = 3 AND (o.next_retry_at IS NULL OR o.next_retry_at <= NOW(3))",
  "o.status = 1 AND o.claimed_at IS NOT NULL AND o.claimed_at <= DATE_SUB(NOW(3), INTERVAL ? MICROSECOND)",
];

// A late markFailed/requeue (from a relay that stalled past the claim timeout)
// must not resurrect a row another relay already finished.
const LIVE_STATUSES = `${OUTBOX_STATUS_CODE.pending}, ${OUTBOX_STATUS_CODE.processing}`;

/**
 * Express a retry instant as a delay from the server clock. A bound JS Date
 * goes through mysql2's local-time serialiser while the claim compares with
 * NOW(3) in the session time zone; the two drift by the TZ offset.
 */
function retryAtSql(at: Date | null): { sql: string; values: number[] } {
  if (!at) return { sql: "NULL", values: [] };
  const delayUs = Math.max(0, Math.round((at.getTime() - Date.now()) * 1000));
  return { sql: "DATE_ADD(NOW(3), INTERVAL ? MICROSECOND)", values: [delayUs] };
}

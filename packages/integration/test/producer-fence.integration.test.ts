import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Pool as MysqlPool, RowDataPacket } from "mysql2/promise";
import type { Pool } from "pg";
import { NoopLogger, ProducerFencedError, Relay } from "@eventferry/core";
import { KafkaPublisher } from "@eventferry/kafka";
import {
  MysqlBinlogRelay,
  MysqlStore,
  createMigrationSql as createMysqlMigrationSql,
} from "@eventferry/mysql";
import {
  PostgresStore,
  PostgresStreamingRelay,
  createMigrationSql,
  createPublicationSql,
} from "@eventferry/postgres";
import {
  brokers,
  collectMessages,
  createTopic,
  mysqlInfo,
  newMysqlPool,
  newPool,
  pgUrl,
  uniqueName,
} from "./helpers.js";

// Two relays share one transactionalId: the older one is fenced while healthy
// rows wait. It must stop and lose nothing; the newer one delivers every row.
const ROWS = 50;
const DONE = 2;

interface StartStop {
  start(): Promise<void>;
  stop(): Promise<void>;
}
interface RowState {
  status: number;
  attempts: number;
}

describe("a relay whose producer is fenced", () => {
  let pg: Pool;
  let mysql: MysqlPool;
  const slots: string[] = [];

  beforeAll(() => {
    pg = newPool();
    mysql = newMysqlPool();
  });
  afterAll(async () => {
    for (const slot of slots) {
      await pg
        .query("SELECT pg_drop_replication_slot($1)", [slot])
        .catch(() => undefined);
    }
    await pg.end();
    await mysql.end();
  });

  const transactionalPublisher = (transactionalId: string) =>
    new KafkaPublisher({ brokers: brokers(), transactional: true, transactionalId });

  async function until(what: string, ready: () => Promise<boolean> | boolean) {
    const deadline = Date.now() + 20_000;
    while (!(await ready())) {
      if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
      await new Promise((r) => setTimeout(r, 50));
    }
  }

  async function check(opts: {
    topic: string;
    makeRelay: (publisher: KafkaPublisher, onError: (e: Error) => void) => StartStop;
    enqueue: (aggregateIds: string[]) => Promise<void>;
    rows: () => Promise<RowState[]>;
  }) {
    const doneCount = async () =>
      (await opts.rows()).filter((r) => r.status === DONE).length;
    const id = uniqueName("order-service");
    const handover = uniqueName("handover");
    await createTopic(opts.topic);
    await createTopic(handover);

    const errors: Error[] = [];
    const older = opts.makeRelay(transactionalPublisher(id), (e) => errors.push(e));
    await older.start();
    await opts.enqueue(["first"]);
    await until("the older relay's first record", async () => (await doneCount()) === 1);

    // kafkajs claims the id with its first transaction, not on connect().
    const newerPublisher = transactionalPublisher(id);
    await newerPublisher.connect();
    const [claimed] = await newerPublisher.publish([
      {
        topic: handover,
        key: null,
        value: Buffer.from("{}"),
        headers: {},
        recordId: "0",
        messageId: "handover",
      },
    ]);
    expect(claimed?.ok).toBe(true);

    const ids = Array.from({ length: ROWS }, (_, i) => `order-${i}`);
    await opts.enqueue(ids);
    await until("the older relay to report the fence", () => errors.length > 0);
    await older.stop(); // joins the relay's own teardown

    expect(errors.filter((e) => e instanceof ProducerFencedError)).toHaveLength(1);
    const waiting = (await opts.rows()).filter((r) => r.status !== DONE);
    expect(waiting).toHaveLength(ROWS);
    // 0 = pending, 3 = failed: both are picked up again; nothing is dead.
    expect(waiting.every((r) => r.status === 0 || r.status === 3)).toBe(true);
    expect(waiting.every((r) => r.attempts === 0)).toBe(true);

    const newer = opts.makeRelay(newerPublisher, () => undefined);
    await newer.start();
    try {
      await until("the newer relay to deliver every row", async () =>
        (await doneCount()) === ROWS + 1,
      );
    } finally {
      await newer.stop();
    }
    const delivered = await collectMessages(opts.topic, ROWS + 1);
    expect(new Set(delivered.map((m) => m.key))).toEqual(new Set(["first", ...ids]));
  }

  function postgresTable(table: string, topic: string) {
    const writer = new PostgresStore({ pool: pg, table });
    return {
      enqueue: async (aggregateIds: string[]) => {
        const client = await pg.connect();
        try {
          await client.query("BEGIN");
          for (const aggregateId of aggregateIds) {
            await writer.enqueue(client, {
              topic,
              aggregateType: "order",
              aggregateId,
              payload: { orderId: aggregateId },
            });
          }
          await client.query("COMMIT");
        } finally {
          client.release();
        }
      },
      rows: async () =>
        (await pg.query<RowState>(`SELECT status, attempts FROM ${table}`)).rows,
    };
  }

  it("polling relay: requeues the rows and stops", async () => {
    const table = uniqueName("orders_outbox");
    const topic = uniqueName("orders");
    await pg.query(createMigrationSql(table));
    await check({
      topic,
      ...postgresTable(table, topic),
      makeRelay: (publisher, onError) =>
        new Relay({
          store: new PostgresStore({ pool: pg, table }),
          publisher,
          pollIntervalMs: 50,
          logger: new NoopLogger(),
          hooks: { onError },
        }),
    });
  });

  it("Postgres streaming relay: leaves the commit for the next relay on the slot", async () => {
    const table = uniqueName("orders_outbox");
    const topic = uniqueName("orders");
    const publication = uniqueName("pub");
    const slot = uniqueName("slot");
    slots.push(slot);
    await pg.query(createMigrationSql(table));
    await pg.query(createPublicationSql(table, publication));
    await check({
      topic,
      ...postgresTable(table, topic),
      makeRelay: (publisher, onError) =>
        new PostgresStreamingRelay({
          store: new PostgresStore({ pool: pg, table, claimFailedOnly: true }),
          publisher,
          replication: { connectionString: pgUrl(), slot, publication, table },
          failedPollIntervalMs: 200,
          logger: new NoopLogger(),
          hooks: { onError },
        }),
    });
  });

  it("MySQL binlog relay: requeues the rows and stops", async () => {
    const table = uniqueName("orders_outbox");
    const topic = uniqueName("orders");
    await mysql.query(createMysqlMigrationSql(table));
    const writer = new MysqlStore({ pool: mysql, table });
    await check({
      topic,
      enqueue: async (aggregateIds) => {
        const conn = await mysql.getConnection();
        try {
          await conn.beginTransaction();
          for (const aggregateId of aggregateIds) {
            await writer.enqueue(conn, {
              topic,
              aggregateType: "order",
              aggregateId,
              payload: { orderId: aggregateId },
            });
          }
          await conn.commit();
        } finally {
          conn.release();
        }
      },
      rows: async () => {
        const [rows] = await mysql.query<(RowState & RowDataPacket)[]>(
          `SELECT status, attempts FROM ${table}`,
        );
        return rows;
      },
      makeRelay: (publisher, onError) =>
        new MysqlBinlogRelay({
          store: new MysqlStore({ pool: mysql, table, claimFailedOnly: true }),
          publisher,
          binlog: {
            ...mysqlInfo(),
            table,
            serverId: 900_000 + Math.floor(Math.random() * 90_000),
            allowPublicKeyRetrieval: true,
          },
          failedPollIntervalMs: 200,
          logger: new NoopLogger(),
          hooks: { onError },
        }),
    });
  });
});

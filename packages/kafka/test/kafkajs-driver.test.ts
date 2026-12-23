import { describe, expect, it } from "vitest";
import { KafkaJsDriver } from "../src/kafkajs-driver.js";
import type { PublishableMessage } from "@eventferry/core";

function msg(over: Partial<PublishableMessage> = {}): PublishableMessage {
  return {
    topic: "orders",
    key: "agg-1",
    value: Buffer.from("{}"),
    headers: {},
    recordId: "1",
    messageId: "m1",
    ...over,
  };
}

/** Records every send/transaction call so we can assert on the args. */
class FakeProducer {
  connected = false;
  sends: any[] = [];
  txnSends: any[] = [];
  committed = 0;
  aborted = 0;
  constructor(private readonly failOnSend: boolean | Error = false) {}

  async connect() {
    this.connected = true;
  }
  async disconnect() {
    this.connected = false;
  }
  async sendBatch(args: any) {
    if (this.failOnSend) throw this.failOnSend === true ? new Error("send failed") : this.failOnSend;
    this.sends.push(args);
  }
  async transaction() {
    const self = this;
    return {
      async sendBatch(args: any) {
        if (self.failOnSend) throw self.failOnSend === true ? new Error("txn send failed") : self.failOnSend;
        self.txnSends.push(args);
      },
      async commit() {
        self.committed++;
      },
      async abort() {
        self.aborted++;
      },
    };
  }
}

/** Subclass that injects the fake producer via the protected test seam. */
class TestKjsDriver extends KafkaJsDriver {
  readonly fake: FakeProducer;
  constructor(opts: ConstructorParameters<typeof KafkaJsDriver>[0], fake = new FakeProducer()) {
    super(opts);
    this.fake = fake;
  }
  protected override async createProducer() {
    return this.fake as any;
  }
}

describe("KafkaJsDriver", () => {
  it("connects and disconnects the producer", async () => {
    const d = new TestKjsDriver({ brokers: ["x"] });
    await d.connect();
    expect(d.fake.connected).toBe(true);
    await d.disconnect();
    expect(d.fake.connected).toBe(false);
  });

  it("throws if sendBatch is called before connect", async () => {
    const d = new TestKjsDriver({ brokers: ["x"] });
    await expect(d.sendBatch([msg()])).rejects.toThrow(/not connected/);
  });

  it("groups by topic and defaults acks to -1", async () => {
    const d = new TestKjsDriver({ brokers: ["x"] });
    await d.connect();
    const results = await d.sendBatch([
      msg({ recordId: "1", topic: "a" }),
      msg({ recordId: "2", topic: "a" }),
      msg({ recordId: "3", topic: "b" }),
    ]);

    expect(results.every((r) => r.ok)).toBe(true);
    expect(d.fake.sends).toHaveLength(1);
    const arg = d.fake.sends[0];
    expect(arg.acks).toBe(-1);
    expect(arg.topicMessages).toHaveLength(2); // topic a + topic b
    const topicA = arg.topicMessages.find((t: any) => t.topic === "a");
    expect(topicA.messages).toHaveLength(2);
  });

  it("passes through acks and compression", async () => {
    const d = new TestKjsDriver({
      brokers: ["x"],
      acks: 1,
      compression: "gzip",
    });
    await d.connect();
    await d.sendBatch([msg()]);
    const arg = d.fake.sends[0];
    expect(arg.acks).toBe(1);
    // kafkajs reads only a top-level numeric codec (CompressionTypes.GZIP = 1).
    expect(arg.compression).toBe(1);
    expect(arg.topicMessages[0].compression).toBeUndefined();
  });

  it('omits compression when set to "none"', async () => {
    const d = new TestKjsDriver({ brokers: ["x"], compression: "none" });
    await d.connect();
    await d.sendBatch([msg()]);
    expect(d.fake.sends[0].compression).toBeUndefined();
    expect(d.fake.sends[0].topicMessages[0].compression).toBeUndefined();
  });

  it("returns failure results when the send throws", async () => {
    const d = new TestKjsDriver({ brokers: ["x"] }, new FakeProducer(true));
    await d.connect();
    const results = await d.sendBatch([msg({ recordId: "9" })]);
    expect(results[0]?.ok).toBe(false);
    expect(results[0]?.error?.message).toBe("send failed");
  });

  describe("transactional", () => {
    it("requires a transactionalId", () => {
      expect(
        () => new TestKjsDriver({ brokers: ["x"], transactional: true }),
      ).toThrow(/transactionalId/);
    });

    it("commits the transaction on success", async () => {
      const d = new TestKjsDriver({
        brokers: ["x"],
        transactional: true,
        transactionalId: "tx-1",
      });
      await d.connect();
      const results = await d.sendBatch([msg()]);
      expect(results[0]?.ok).toBe(true);
      expect(d.fake.committed).toBe(1);
      expect(d.fake.aborted).toBe(0);
    });

    it("aborts the transaction and reports failure on error", async () => {
      const d = new TestKjsDriver(
        { brokers: ["x"], transactional: true, transactionalId: "tx-1" },
        new FakeProducer(true),
      );
      await d.connect();
      const results = await d.sendBatch([msg()]);
      expect(results[0]?.ok).toBe(false);
      expect(d.fake.aborted).toBe(1);
      expect(d.fake.committed).toBe(0);
    });
  });
});

describe("KafkaJsDriver connect lifecycle", () => {
  class CountingDriver extends KafkaJsDriver {
    created = 0;
    constructor(private readonly make: () => FakeProducer) {
      super({ brokers: ["x"] });
    }
    protected override async createProducer() {
      this.created++;
      return this.make() as any;
    }
  }

  it("a failed connect leaves the driver disconnected", async () => {
    const broken = new FakeProducer();
    broken.connect = async () => {
      throw new Error("broker down");
    };
    const d = new CountingDriver(() => broken);
    await expect(d.connect()).rejects.toThrow("broker down");
    await expect(d.sendBatch([msg()])).rejects.toThrow(/not connected/);
  });

  it("a second connect() does not create a second producer", async () => {
    const d = new CountingDriver(() => new FakeProducer());
    await d.connect();
    await d.connect();
    expect(d.created).toBe(1);
  });

  it("overlapping connect() calls share one producer (no txn-id fencing)", async () => {
    const d = new CountingDriver(() => new FakeProducer());
    await Promise.all([d.connect(), d.connect()]);
    expect(d.created).toBe(1);
  });

  it("a failed connect disconnects the half-open producer", async () => {
    const broken = new FakeProducer();
    let disconnects = 0;
    broken.connect = async () => {
      throw new Error("broker down");
    };
    broken.disconnect = async () => {
      disconnects++;
    };
    const d = new CountingDriver(() => broken);
    await expect(d.connect()).rejects.toThrow("broker down");
    expect(disconnects).toBe(1);
  });
});

describe("KafkaJsDriver producer replacement", () => {
  /** A broker error as kafkajs raises it. */
  const protocolError = (type: string, code: number) =>
    Object.assign(new Error(type), {
      name: "KafkaJSProtocolError",
      type,
      code,
      retriable: false,
    });

  /** Hands out the given producers in order, one per connect. */
  class SequenceDriver extends KafkaJsDriver {
    created = 0;
    constructor(private readonly producers: FakeProducer[], transactional: boolean) {
      super({
        brokers: ["x"],
        ...(transactional ? { transactional, transactionalId: "order-service" } : {}),
      });
    }
    protected override async createProducer() {
      return this.producers[this.created++] as any;
    }
  }

  it.each([
    ["OUT_OF_ORDER_SEQUENCE_NUMBER", 45, true],
    ["OUT_OF_ORDER_SEQUENCE_NUMBER", 45, false],
    ["UNKNOWN_PRODUCER_ID", 59, true],
    ["UNKNOWN_PRODUCER_ID", 59, false],
  ])("%s (%i, transactional=%s): retriable, and the next send uses a new producer", async (type, code, transactional) => {
    const broken = new FakeProducer(protocolError(type, code));
    const fresh = new FakeProducer();
    const d = new SequenceDriver([broken, fresh], transactional);
    await d.connect();

    const failed = await d.sendBatch([msg()]);
    expect(failed[0]).toMatchObject({ ok: false, errorKind: "retriable" });
    expect(d.created).toBe(1); // nothing is replaced until there is work to send

    const retried = await d.sendBatch([msg()]);
    expect(retried[0]?.ok).toBe(true);
    expect(d.created).toBe(2);
    expect(broken.connected).toBe(false);
  });

  /** Its commit fails, and so does the abort that follows. */
  function stuckInTransaction(commitError: Error, abortError: Error): FakeProducer {
    const producer = new FakeProducer();
    producer.transaction = async () => ({
      async sendBatch() {},
      async commit() {
        throw commitError;
      },
      async abort() {
        throw abortError;
      },
    });
    return producer;
  }

  it("replaces a producer that could not abort: kafkajs leaves it stuck in the transaction", async () => {
    const stuck = stuckInTransaction(
      protocolError("UNKNOWN", -1), // Kafka's answer to a takeover during commit
      new Error("cannot abort while committing"),
    );
    const d = new SequenceDriver([stuck, new FakeProducer()], true);
    await d.connect();

    const failed = await d.sendBatch([msg()]);
    expect(failed[0]).toMatchObject({ ok: false, errorKind: "retriable" });
    expect((await d.sendBatch([msg()]))[0]?.ok).toBe(true);
    expect(d.created).toBe(2);
  });

  it("keeps a fenced producer: replacing it would take the id back", async () => {
    const fenced = stuckInTransaction(
      protocolError("INVALID_PRODUCER_EPOCH", 47),
      new Error("cannot abort while committing"),
    );
    const d = new SequenceDriver([fenced, new FakeProducer()], true);
    await d.connect();
    expect((await d.sendBatch([msg()]))[0]?.errorKind).toBe("fenced");
    expect((await d.sendBatch([msg()]))[0]?.errorKind).toBe("fenced");
    expect(d.created).toBe(1);
  });

  it("keeps the producer after an ordinary failure", async () => {
    const d = new SequenceDriver(
      [new FakeProducer(protocolError("NOT_LEADER_FOR_PARTITION", 6))],
      true,
    );
    await d.connect();
    await d.sendBatch([msg()]);
    await d.sendBatch([msg()]);
    expect(d.created).toBe(1);
  });

  it("reports a failed replacement as failed sends and tries again on the next one", async () => {
    const unreachable = new FakeProducer();
    unreachable.connect = async () => {
      throw new Error("broker down");
    };
    const d = new SequenceDriver(
      [
        new FakeProducer(protocolError("UNKNOWN_PRODUCER_ID", 59)),
        unreachable,
        new FakeProducer(),
      ],
      true,
    );
    await d.connect();
    await d.sendBatch([msg()]);

    const down = await d.sendBatch([msg()]);
    expect(down[0]).toMatchObject({ ok: false, errorKind: "retriable" });
    expect(down[0]?.error?.message).toBe("broker down");
    expect((await d.sendBatch([msg()]))[0]?.ok).toBe(true);
  });

  it("disconnect() after a sequence error does not reopen a producer", async () => {
    const d = new SequenceDriver(
      [new FakeProducer(protocolError("UNKNOWN_PRODUCER_ID", 59)), new FakeProducer()],
      true,
    );
    await d.connect();
    await d.sendBatch([msg()]);
    await d.disconnect();
    await expect(d.sendBatch([msg()])).rejects.toThrow(/not connected/);
    expect(d.created).toBe(1);
  });
});

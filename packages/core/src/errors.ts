import type { StandardSchemaV1 } from "./standard-schema.js";
import type { RelayHooks } from "./types.js";

/**
 * Thrown when an outbox payload fails its topic's schema — at `enqueue`
 * (before the DB insert) or at `decode` (malformed bytes / schema mismatch).
 * Carries the topic and the validator's structured issues for diagnostics.
 */
export class OutboxValidationError extends Error {
  readonly topic: string;
  readonly issues: ReadonlyArray<StandardSchemaV1.Issue>;

  constructor(
    topic: string,
    issues: ReadonlyArray<StandardSchemaV1.Issue>,
    options?: { cause?: unknown },
  ) {
    const first = issues[0]?.message ?? "unknown validation error";
    super(`Outbox payload for "${topic}" failed validation: ${first}`, options);
    this.name = "OutboxValidationError";
    this.topic = topic;
    this.issues = issues;
  }
}

/**
 * Kafka took the producer's transactional identity away. The relay requeues the
 * unsent records, stops, and passes this error to {@link RelayHooks.onError};
 * `cause` is the broker's error.
 */
export class ProducerFencedError extends Error {
  constructor(cause: Error) {
    super(
      `Kafka fenced this relay's producer (${cause.message}): another instance uses the same transactionalId, ` +
        "or the broker timed out the transaction. The unsent records went back to the outbox. " +
        "Give every relay instance its own transactionalId.",
      { cause },
    );
    this.name = "ProducerFencedError";
  }
}

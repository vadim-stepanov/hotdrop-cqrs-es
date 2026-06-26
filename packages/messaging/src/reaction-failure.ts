// Thrown by a reactor whose domain work must ROLL BACK (e.g. a partial portion
// reservation) yet still publish a compensating/failure event. The consume() wrapper
// catches it, rolls back the work transaction, then emits `type`/`payload` (keyed by
// `key` = orderId) in a fresh transaction together with the inbox row. Any other error
// propagates so Kafka redelivers (at-least-once; the inbox dedupes the retry).
export class ReactionFailure extends Error {
  constructor(
    readonly type: string,
    readonly payload: { orderId: string } & Record<string, unknown>,
    readonly key: string,
  ) {
    super(`reaction failed → ${type}`);
    this.name = "ReactionFailure";
  }
}

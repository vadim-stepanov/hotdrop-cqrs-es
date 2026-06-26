import { Inject, Injectable } from "@nestjs/common";
import {
  EventStoreDBClient,
  NO_STREAM,
  StreamNotFoundError,
  jsonEvent,
} from "@eventstore/db-client";
import { createOutboxMessage } from "@hotdrop/messaging";
import { EVENT_STORE } from "../eventstore/eventstore.module";
import { fold, initialState, type OrderState } from "./order.aggregate";
import type { OrderEvent } from "./order.events";

export function orderStreamName(orderId: string): string {
  return `order-${orderId}`;
}

export interface LoadedOrder {
  state: OrderState;
  /** Stream revision of the last event, or null if the stream does not exist yet. */
  revision: bigint | null;
}

// The aggregate repository over EventStoreDB: load = read the order's stream and fold it;
// append = write new events with optimistic concurrency (expectedRevision), which is how the
// order-service stays idempotent without an inbox — a racing/duplicate append fails the
// version check and is retried against the now-current state.
@Injectable()
export class OrderRepository {
  constructor(@Inject(EVENT_STORE) private readonly client: EventStoreDBClient) {}

  async load(orderId: string): Promise<LoadedOrder> {
    const events: OrderEvent[] = [];
    let revision: bigint | null = null;
    try {
      for await (const resolved of this.client.readStream(orderStreamName(orderId))) {
        if (!resolved.event) {
          continue;
        }
        events.push({ type: resolved.event.type, data: resolved.event.data } as OrderEvent);
        revision = resolved.event.revision;
      }
    } catch (error) {
      if (error instanceof StreamNotFoundError) {
        return { state: initialState(orderId), revision: null };
      }
      throw error;
    }
    return { state: fold(orderId, events), revision };
  }

  // Append events at the expected revision. `null` revision means the stream must not exist yet
  // (the OrderPlaced create). Returns the new last revision.
  async append(
    orderId: string,
    events: OrderEvent[],
    expectedRevision: bigint | null,
  ): Promise<bigint> {
    // Capture the active W3C traceparent into event metadata, so a subscriber (process manager /
    // projector) can continue the saga's trace across the event-store hop — the ES analogue of
    // the tracing-through-outbox pattern (one placed order = one trace).
    const traceparent = createOutboxMessage("order.append", {}).traceparent;
    const metadata = traceparent ? { traceparent } : {};
    const result = await this.client.appendToStream(
      orderStreamName(orderId),
      events.map((e) =>
        jsonEvent({ type: e.type, data: e.data as Record<string, unknown>, metadata }),
      ),
      { expectedRevision: expectedRevision === null ? NO_STREAM : expectedRevision },
    );
    return result.nextExpectedRevision;
  }

  static traceparentOf(metadata: unknown): string | undefined {
    return (metadata as { traceparent?: string } | undefined)?.traceparent;
  }
}

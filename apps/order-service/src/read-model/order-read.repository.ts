import { Inject, Injectable } from "@nestjs/common";
import type { Collection, Db } from "mongodb";
import { READ_DB } from "./mongo.module";

// The order read model (CQRS query side). One denormalized document per order, projected from
// the event stream. `revision` is the last applied stream revision — transitions are guarded by
// it so replays are idempotent (apply only moves the revision forward). Reads serve the
// gateway's GET /orders[/:id] and the WebSocket tracking.

export interface OrderReadLine {
  dropId: string;
  qty: number;
  unitPriceCents: number;
}

interface OrderReadDoc {
  _id: string;
  customerId: string;
  status: string;
  deliveryAddress: string;
  totalCents: number;
  lines: OrderReadLine[];
  revision: number;
  history: { status: string; at: string }[];
  updatedAt: string;
}

export interface OrderReadView {
  id: string;
  customerId: string;
  status: string;
  deliveryAddress: string;
  totalCents: number;
  lines: OrderReadLine[];
}

@Injectable()
export class OrderReadRepository {
  private readonly orders: Collection<OrderReadDoc>;

  constructor(@Inject(READ_DB) db: Db) {
    this.orders = db.collection<OrderReadDoc>("orders");
  }

  // Project the creating event. Idempotent via $setOnInsert: a replay (subscription re-delivers
  // OrderPlaced after the inline read-your-writes projection) is a no-op. Returns true only when
  // the document was actually inserted, so callers emit tracking events exactly once.
  async projectPlaced(
    orderId: string,
    data: {
      customerId: string;
      deliveryAddress: string;
      totalCents: number;
      lines: OrderReadLine[];
      status: string;
    },
  ): Promise<boolean> {
    const now = new Date().toISOString();
    const result = await this.orders.updateOne(
      { _id: orderId },
      {
        $setOnInsert: {
          customerId: data.customerId,
          deliveryAddress: data.deliveryAddress,
          totalCents: data.totalCents,
          lines: data.lines,
          status: data.status,
          revision: 0,
          history: [{ status: data.status, at: now }],
          updatedAt: now,
        },
      },
      { upsert: true },
    );
    return (result.upsertedCount ?? 0) > 0;
  }

  // Project a status transition. The revision guard ({ revision: { $lt } }) makes it idempotent:
  // a re-delivered or out-of-order event whose revision is not newer is a no-op. Returns true
  // only when the transition actually moved the document forward.
  async projectStatus(orderId: string, status: string, revision: number): Promise<boolean> {
    const now = new Date().toISOString();
    const result = await this.orders.updateOne(
      { _id: orderId, revision: { $lt: revision } },
      {
        $set: { status, revision, updatedAt: now },
        $push: { history: { status, at: now } },
      },
    );
    return result.modifiedCount > 0;
  }

  async get(orderId: string): Promise<OrderReadView | null> {
    const doc = await this.orders.findOne({ _id: orderId });
    return doc ? this.toView(doc) : null;
  }

  async list(customerId: string): Promise<OrderReadView[]> {
    const docs = await this.orders
      .find({ customerId })
      .sort({ updatedAt: -1 })
      .toArray();
    return docs.map((d) => this.toView(d));
  }

  private toView(doc: OrderReadDoc): OrderReadView {
    return {
      id: doc._id,
      customerId: doc.customerId,
      status: doc.status,
      deliveryAddress: doc.deliveryAddress,
      totalCents: doc.totalCents,
      lines: doc.lines,
    };
  }
}

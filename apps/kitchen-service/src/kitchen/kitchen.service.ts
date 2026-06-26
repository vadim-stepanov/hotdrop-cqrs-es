import { Injectable } from "@nestjs/common";
import { ReactionFailure, createOutboxMessage } from "@hotdrop/messaging";
import { SagaResult } from "@hotdrop/contracts";
import type {
  OrderAcceptedResult,
  OrderRejectedByKitchenResult,
  PortionsReleasedResult,
  PortionsReservedResult,
  ReservePortionsCommand,
} from "@hotdrop/contracts";
import { AppConfigService } from "../config/config.service";
import { PrismaService } from "../prisma/prisma.service";
import type { Prisma } from "../generated/prisma/client";

type Tx = Prisma.TransactionClient;
type OutboxRow = {
  id: string;
  type: string;
  payload: Prisma.InputJsonValue;
  key: string;
  traceParent: string | null;
};

// Kitchen reactor. Reserve is the saga's first failable step (atomic conditional decrement
// → SOLD_OUT). Accept and release react to the process manager's commands. Every reaction is
// idempotent (inbox) and finds its reservation by orderId.
@Injectable()
export class KitchenService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly config: AppConfigService,
  ) {}

  // React to ReservePortions: reserve portions. Each line is an atomic conditional decrement;
  // a short line throws ReactionFailure → the transaction rolls back any earlier decrements
  // and PortionsSoldOut is emitted instead. Row locks serialize the race for the last
  // portions, so inventory is never oversold.
  reservePortions(messageId: string, cmd: ReservePortionsCommand): Promise<void> {
    return this.consume(messageId, async (tx) => {
      for (const line of cmd.lines) {
        const res = await tx.drop.updateMany({
          where: { id: line.dropId, available: { gte: line.qty } },
          data: { available: { decrement: line.qty }, reserved: { increment: line.qty } },
        });
        if (res.count === 0) {
          throw new ReactionFailure(
            SagaResult.PortionsSoldOut,
            { orderId: cmd.orderId, reason: "SOLD_OUT" },
            cmd.orderId,
          );
        }
      }
      const expiresAt = new Date(Date.now() + this.config.portionReservationTtlSeconds * 1000);
      const reservation = await tx.reservation.create({
        data: {
          orderId: cmd.orderId,
          deliveryAddress: cmd.deliveryAddress,
          expiresAt,
          items: { create: cmd.lines.map((l) => ({ dropId: l.dropId, qty: l.qty })) },
        },
      });
      const reserved: PortionsReservedResult = {
        orderId: cmd.orderId,
        reservationId: reservation.id,
      };
      await this.emit(tx, SagaResult.PortionsReserved, reserved, cmd.orderId);
    });
  }

  // React to AcceptOrder: the chef commits to cook. Emulated rejection (knob) restores
  // inventory and emits OrderRejectedByKitchen (→ payment voids, order cancels); otherwise
  // confirm the reservation and emit OrderAccepted.
  acceptOrder(messageId: string, orderId: string): Promise<void> {
    return this.consume(messageId, async (tx) => {
      const reservation = await tx.reservation.findUnique({
        where: { orderId },
        include: { items: true },
      });
      if (!reservation || reservation.status !== "HELD") {
        return; // already released/confirmed (compensated or duplicate)
      }
      if (Math.random() < this.config.kitchenRejectRate) {
        await this.restoreInventory(tx, reservation.items);
        await tx.reservation.update({ where: { orderId }, data: { status: "RELEASED" } });
        const rejected: OrderRejectedByKitchenResult = { orderId, reason: "KITCHEN_REJECTED" };
        await this.emit(tx, SagaResult.OrderRejectedByKitchen, rejected, orderId);
        const released: PortionsReleasedResult = { orderId };
        await this.emit(tx, SagaResult.PortionsReleased, released, orderId);
        return;
      }
      await tx.reservation.update({ where: { orderId }, data: { status: "CONFIRMED" } });
      const accepted: OrderAcceptedResult = { orderId };
      await this.emit(tx, SagaResult.OrderAccepted, accepted, orderId);
    });
  }

  // React to ReleasePortions (compensation): restore inventory and mark the reservation
  // released. Idempotent — an already-released reservation (or none yet) is a no-op.
  releasePortions(messageId: string, orderId: string): Promise<void> {
    return this.consume(messageId, async (tx) => {
      const reservation = await tx.reservation.findUnique({
        where: { orderId },
        include: { items: true },
      });
      if (!reservation || reservation.status === "RELEASED") {
        return;
      }
      await this.restoreInventory(tx, reservation.items);
      await tx.reservation.update({ where: { orderId }, data: { status: "RELEASED" } });
      const released: PortionsReleasedResult = { orderId };
      await this.emit(tx, SagaResult.PortionsReleased, released, orderId);
    });
  }

  // Background safety net: release portions held by reservations whose TTL lapsed
  // while still HELD (a saga that stalled before payment/accept, e.g. a cancel that raced
  // ahead of the reservation). Confirmed reservations are untouched. Returns count released.
  async releaseExpiredReservations(): Promise<number> {
    const expired = await this.prisma.reservation.findMany({
      where: { status: "HELD", expiresAt: { lt: new Date() } },
      include: { items: true },
    });
    let released = 0;
    for (const reservation of expired) {
      const didRelease = await this.prisma.$transaction(async (tx) => {
        const current = await tx.reservation.findUnique({ where: { id: reservation.id } });
        if (!current || current.status !== "HELD") {
          return false; // accepted/released concurrently
        }
        await this.restoreInventory(tx, reservation.items);
        await tx.reservation.update({ where: { id: reservation.id }, data: { status: "RELEASED" } });
        return true;
      });
      if (didRelease) {
        released += 1;
      }
    }
    return released;
  }

  private async restoreInventory(tx: Tx, items: { dropId: string; qty: number }[]): Promise<void> {
    for (const item of items) {
      await tx.drop.update({
        where: { id: item.dropId },
        data: { available: { increment: item.qty }, reserved: { decrement: item.qty } },
      });
    }
  }

  // Atomic inbox-dedupe + domain + emitted events in one transaction. A ReactionFailure
  // rolls the work back and re-emits its compensating event in a fresh transaction; any
  // other error propagates so Kafka redelivers (the inbox dedupes the retry).
  private async consume(messageId: string, work: (tx: Tx) => Promise<void>): Promise<void> {
    if (await this.prisma.inboxMessage.findUnique({ where: { messageId } })) {
      return;
    }
    try {
      await this.prisma.$transaction(async (tx) => {
        await work(tx);
        await tx.inboxMessage.create({ data: { messageId } });
      });
    } catch (error) {
      if (error instanceof ReactionFailure) {
        await this.prisma.$transaction(async (tx) => {
          await tx.outboxMessage.create({ data: this.row(error.type, error.payload, error.key) });
          await tx.inboxMessage.create({ data: { messageId } });
        });
        return;
      }
      throw error;
    }
  }

  private emit(tx: Tx, type: string, payload: unknown, key: string): Promise<unknown> {
    return tx.outboxMessage.create({ data: this.row(type, payload, key) });
  }

  private row(type: string, payload: unknown, key: string): OutboxRow {
    const message = createOutboxMessage(type, payload, key);
    return {
      id: message.id,
      type: message.type,
      payload: message.payload as Prisma.InputJsonValue,
      key: message.key ?? key,
      traceParent: message.traceparent ?? null,
    };
  }
}

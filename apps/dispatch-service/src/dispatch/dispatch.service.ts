import { Injectable, Logger } from "@nestjs/common";
import { createOutboxMessage } from "@hotdrop/messaging";
import { SagaResult } from "@hotdrop/contracts";
import type {
  CourierAssignedResult,
  CourierUnassignedResult,
  DeliveryCompletedResult,
  NoCourierAvailableResult,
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

const MAX_COURIER_OFFERS = 3;
const DELIVERY_SIMULATION_MS = 500;

// Emulated gig dispatch reactor: reacts to the process manager's commands. On AssignCourier,
// offer the order to candidate couriers (each declines with a configurable probability); on
// acceptance create the assignment + delivery and emit CourierAssigned, otherwise exhaust
// candidates → NoCourierAvailable. The emulator then runs the delivery and emits
// DeliveryCompleted so payment can capture. On UnassignCourier, release the assignment.
@Injectable()
export class DispatchService {
  private readonly logger = new Logger(DispatchService.name);

  constructor(
    private readonly prisma: PrismaService,
    private readonly config: AppConfigService,
  ) {}

  // React to AssignCourier: assign a courier (idempotent on messageId).
  async assignCourier(messageId: string, orderId: string): Promise<void> {
    await this.delay(this.config.courierLatencyMs);
    const courierId = this.matchCourier();
    await this.consume(messageId, async (tx) => {
      if (!courierId) {
        const event: NoCourierAvailableResult = { orderId, reason: "NO_COURIER" };
        await this.emit(tx, SagaResult.NoCourierAvailable, event, orderId);
        return;
      }
      const assignment = await tx.courierAssignment.create({
        data: { orderId, courierId, status: "ACCEPTED" },
      });
      await tx.delivery.create({
        data: { orderId, assignmentId: assignment.id, status: "ASSIGNED" },
      });
      const event: CourierAssignedResult = { orderId, assignmentId: assignment.id };
      await this.emit(tx, SagaResult.CourierAssigned, event, orderId);
    });
    // Emulated courier: after a short delay the delivery completes (DeliveryCompleted).
    if (courierId) {
      setTimeout(() => void this.completeDelivery(orderId), DELIVERY_SIMULATION_MS);
    }
  }

  // React to UnassignCourier (compensation): cancel the order's courier assignment. Idempotent
  // — no assignment or an already-cancelled one still emits CourierUnassigned. A delivered
  // order is left intact (compensation no longer applies) but still acknowledged.
  unassignCourier(messageId: string, orderId: string): Promise<void> {
    return this.consume(messageId, async (tx) => {
      const assignment = await tx.courierAssignment.findFirst({ where: { orderId } });
      if (assignment && assignment.status !== "CANCELLED") {
        await tx.courierAssignment.update({
          where: { id: assignment.id },
          data: { status: "CANCELLED" },
        });
      }
      const event: CourierUnassignedResult = { orderId };
      await this.emit(tx, SagaResult.CourierUnassigned, event, orderId);
    });
  }

  private async completeDelivery(orderId: string): Promise<void> {
    try {
      await this.prisma.$transaction(async (tx) => {
        const delivery = await tx.delivery.findUnique({ where: { orderId } });
        if (!delivery || delivery.status === "DELIVERED") {
          return;
        }
        await tx.delivery.update({ where: { orderId }, data: { status: "DELIVERED" } });
        const event: DeliveryCompletedResult = { orderId };
        await tx.outboxMessage.create({ data: this.row(SagaResult.DeliveryCompleted, event, orderId) });
      });
    } catch (error) {
      this.logger.error(
        `delivery completion failed for ${orderId}`,
        error instanceof Error ? error.stack : String(error),
      );
    }
  }

  // Offer to up to N candidates; the first that doesn't decline takes it.
  private matchCourier(): string | null {
    for (let offer = 0; offer < MAX_COURIER_OFFERS; offer += 1) {
      if (Math.random() >= this.config.courierDeclineRate) {
        return `courier-${crypto.randomUUID().slice(0, 8)}`;
      }
    }
    return null;
  }

  private async consume(messageId: string, work: (tx: Tx) => Promise<void>): Promise<void> {
    if (await this.prisma.inboxMessage.findUnique({ where: { messageId } })) {
      return;
    }
    await this.prisma.$transaction(async (tx) => {
      await work(tx);
      await tx.inboxMessage.create({ data: { messageId } });
    });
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

  private delay(ms: number): Promise<void> {
    return ms > 0 ? new Promise((resolve) => setTimeout(resolve, ms)) : Promise.resolve();
  }
}

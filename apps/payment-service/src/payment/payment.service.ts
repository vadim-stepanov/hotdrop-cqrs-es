import { Injectable } from "@nestjs/common";
import { createOutboxMessage } from "@hotdrop/messaging";
import { SagaResult } from "@hotdrop/contracts";
import type {
  AuthorizePaymentCommand,
  PaymentAuthorizedResult,
  PaymentCapturedResult,
  PaymentDeclinedResult,
  PaymentVoidedResult,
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

// Emulated payment gateway reactor: simulated latency + a configurable decline rate,
// idempotent by orderId (a retried authorize never double-charges). Each reaction reacts to
// the process manager's command, finds its own payment by orderId and emits the result.
@Injectable()
export class PaymentService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly config: AppConfigService,
  ) {}

  // React to AuthorizePayment: authorize a hold for the order amount. The latency/decline
  // are decided up front (the emulated external call); the DB effect + emitted result happen
  // in the idempotent transaction.
  async authorize(messageId: string, cmd: AuthorizePaymentCommand): Promise<void> {
    await this.delay(this.config.paymentLatencyMs);
    const declined = Math.random() < this.config.paymentFailureRate;
    await this.consume(messageId, async (tx) => {
      const existing = await tx.payment.findUnique({ where: { orderId: cmd.orderId } });
      if (existing) {
        const authorized: PaymentAuthorizedResult = { orderId: cmd.orderId, paymentId: existing.id };
        await this.emit(tx, SagaResult.PaymentAuthorized, authorized, cmd.orderId);
        return;
      }
      if (declined) {
        const result: PaymentDeclinedResult = { orderId: cmd.orderId, reason: "PAYMENT_DECLINED" };
        await this.emit(tx, SagaResult.PaymentDeclined, result, cmd.orderId);
        return;
      }
      const payment = await tx.payment.create({
        data: { orderId: cmd.orderId, status: "AUTHORIZED", amountCents: cmd.amountCents },
      });
      const authorized: PaymentAuthorizedResult = { orderId: cmd.orderId, paymentId: payment.id };
      await this.emit(tx, SagaResult.PaymentAuthorized, authorized, cmd.orderId);
    });
  }

  // React to CapturePayment: capture the authorized hold. Idempotent — only an AUTHORIZED
  // payment is captured (a retry or a voided/captured payment is a no-op).
  capture(messageId: string, orderId: string): Promise<void> {
    return this.consume(messageId, async (tx) => {
      const payment = await tx.payment.findUnique({ where: { orderId } });
      if (!payment || payment.status !== "AUTHORIZED") {
        return;
      }
      await tx.payment.update({ where: { orderId }, data: { status: "CAPTURED" } });
      const captured: PaymentCapturedResult = { orderId };
      await this.emit(tx, SagaResult.PaymentCaptured, captured, orderId);
    });
  }

  // React to VoidPayment (compensation): void the not-yet-captured hold (domain — Void, not
  // Refund, before capture). Idempotent.
  voidPayment(messageId: string, orderId: string): Promise<void> {
    return this.consume(messageId, async (tx) => {
      const payment = await tx.payment.findUnique({ where: { orderId } });
      if (!payment || payment.status !== "AUTHORIZED") {
        return;
      }
      await tx.payment.update({ where: { orderId }, data: { status: "VOIDED" } });
      const voided: PaymentVoidedResult = { orderId };
      await this.emit(tx, SagaResult.PaymentVoided, voided, orderId);
    });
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

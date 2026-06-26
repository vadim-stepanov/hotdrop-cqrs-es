import { Controller } from "@nestjs/common";
import { CommandBus } from "@nestjs/cqrs";
import { EventPattern, Payload } from "@nestjs/microservices";
import { SagaResult } from "@hotdrop/contracts";
import { runWithTraceparent } from "@hotdrop/telemetry";
import type {
  CourierAssignedResult,
  CourierUnassignedResult,
  DeliveryCompletedResult,
  NoCourierAvailableResult,
  OrderAcceptedResult,
  OrderRejectedByKitchenResult,
  PaymentAuthorizedResult,
  PaymentCapturedResult,
  PaymentDeclinedResult,
  PaymentVoidedResult,
  PortionsReleasedResult,
  PortionsReservedResult,
  PortionsSoldOutResult,
} from "@hotdrop/contracts";
import type { MessageEnvelope } from "@hotdrop/messaging";
import { ApplySagaResultCommand } from "./commands/apply-saga-result.command";
import type { OrderEvent } from "./order.events";

const NO_DATA: Record<string, never> = {};

// Inbound Kafka: a CRUD participant finished a saga step and reports the fact. Each result is
// mapped to the matching aggregate event and applied to the order's stream (the handler guards
// ordering/duplication). This consumer plus the process manager close the loop: result → append
// → the process manager reacts to the new event → next command.
@Controller()
export class ResultsConsumer {
  constructor(private readonly commands: CommandBus) {}

  @EventPattern(SagaResult.PortionsReserved)
  onPortionsReserved(@Payload() env: MessageEnvelope<PortionsReservedResult>): Promise<void> {
    return this.apply(env, env.data.orderId, {
      type: "PortionsReserved",
      data: { reservationId: env.data.reservationId },
    });
  }

  @EventPattern(SagaResult.PortionsSoldOut)
  onPortionsSoldOut(@Payload() env: MessageEnvelope<PortionsSoldOutResult>): Promise<void> {
    return this.apply(env, env.data.orderId, { type: "PortionsSoldOut", data: { reason: env.data.reason } });
  }

  @EventPattern(SagaResult.PaymentAuthorized)
  onPaymentAuthorized(@Payload() env: MessageEnvelope<PaymentAuthorizedResult>): Promise<void> {
    return this.apply(env, env.data.orderId, {
      type: "PaymentAuthorized",
      data: { paymentId: env.data.paymentId },
    });
  }

  @EventPattern(SagaResult.PaymentDeclined)
  onPaymentDeclined(@Payload() env: MessageEnvelope<PaymentDeclinedResult>): Promise<void> {
    return this.apply(env, env.data.orderId, { type: "PaymentDeclined", data: { reason: env.data.reason } });
  }

  @EventPattern(SagaResult.OrderAccepted)
  onOrderAccepted(@Payload() env: MessageEnvelope<OrderAcceptedResult>): Promise<void> {
    return this.apply(env, env.data.orderId, { type: "OrderAccepted", data: NO_DATA });
  }

  @EventPattern(SagaResult.OrderRejectedByKitchen)
  onOrderRejectedByKitchen(@Payload() env: MessageEnvelope<OrderRejectedByKitchenResult>): Promise<void> {
    return this.apply(env, env.data.orderId, {
      type: "OrderRejectedByKitchen",
      data: { reason: env.data.reason },
    });
  }

  @EventPattern(SagaResult.CourierAssigned)
  onCourierAssigned(@Payload() env: MessageEnvelope<CourierAssignedResult>): Promise<void> {
    return this.apply(env, env.data.orderId, {
      type: "CourierAssigned",
      data: { assignmentId: env.data.assignmentId },
    });
  }

  @EventPattern(SagaResult.NoCourierAvailable)
  onNoCourierAvailable(@Payload() env: MessageEnvelope<NoCourierAvailableResult>): Promise<void> {
    return this.apply(env, env.data.orderId, {
      type: "NoCourierAvailable",
      data: { reason: env.data.reason },
    });
  }

  @EventPattern(SagaResult.DeliveryCompleted)
  onDeliveryCompleted(@Payload() env: MessageEnvelope<DeliveryCompletedResult>): Promise<void> {
    return this.apply(env, env.data.orderId, { type: "DeliveryCompleted", data: NO_DATA });
  }

  @EventPattern(SagaResult.PaymentCaptured)
  onPaymentCaptured(@Payload() env: MessageEnvelope<PaymentCapturedResult>): Promise<void> {
    return this.apply(env, env.data.orderId, { type: "PaymentCaptured", data: NO_DATA });
  }

  @EventPattern(SagaResult.PortionsReleased)
  onPortionsReleased(@Payload() env: MessageEnvelope<PortionsReleasedResult>): Promise<void> {
    return this.apply(env, env.data.orderId, { type: "PortionsReleased", data: NO_DATA });
  }

  @EventPattern(SagaResult.PaymentVoided)
  onPaymentVoided(@Payload() env: MessageEnvelope<PaymentVoidedResult>): Promise<void> {
    return this.apply(env, env.data.orderId, { type: "PaymentVoided", data: NO_DATA });
  }

  @EventPattern(SagaResult.CourierUnassigned)
  onCourierUnassigned(@Payload() env: MessageEnvelope<CourierUnassignedResult>): Promise<void> {
    return this.apply(env, env.data.orderId, { type: "CourierUnassigned", data: NO_DATA });
  }

  private apply(env: MessageEnvelope<unknown>, orderId: string, event: OrderEvent): Promise<void> {
    return runWithTraceparent(env.traceparent, `order apply ${event.type}`, () =>
      this.commands.execute(new ApplySagaResultCommand(orderId, event)),
    );
  }
}

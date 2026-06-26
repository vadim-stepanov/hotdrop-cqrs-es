import { Controller, Logger } from "@nestjs/common";
import { EventPattern, Payload } from "@nestjs/microservices";
import { OrderEvent, SUPPORT_TICKET_CREATED } from "@hotdrop/contracts";
import { runWithTraceparent } from "@hotdrop/telemetry";
import type {
  OrderCancelledEvent,
  OrderCompletedEvent,
  OrderConfirmedEvent,
  OrderRejectedEvent,
  SupportTicketCreatedEvent,
} from "@hotdrop/contracts";
import type { MessageEnvelope } from "@hotdrop/messaging";

// Emulated notification delivery: logs the reaction under the originating trace. Duplicate
// deliveries are harmless here (a log line), so notifications has no DB/inbox.
@Controller()
export class NotificationsConsumer {
  private readonly logger = new Logger(NotificationsConsumer.name);

  @EventPattern(OrderEvent.Confirmed)
  onConfirmed(@Payload() env: MessageEnvelope<OrderConfirmedEvent>): Promise<void> {
    return this.notify(
      env,
      "notify order_confirmed",
      `order ${env.data.orderId}: confirmed → notify customer ${env.data.customerId}`,
    );
  }

  @EventPattern(OrderEvent.Completed)
  onCompleted(@Payload() env: MessageEnvelope<OrderCompletedEvent>): Promise<void> {
    return this.notify(
      env,
      "notify order_completed",
      `order ${env.data.orderId}: delivered → notify customer ${env.data.customerId}`,
    );
  }

  @EventPattern(OrderEvent.Cancelled)
  onCancelled(@Payload() env: MessageEnvelope<OrderCancelledEvent>): Promise<void> {
    return this.notify(
      env,
      "notify order_cancelled",
      `order ${env.data.orderId}: cancelled (${env.data.reason}) → notify ${env.data.customerId}`,
    );
  }

  @EventPattern(OrderEvent.Rejected)
  onRejected(@Payload() env: MessageEnvelope<OrderRejectedEvent>): Promise<void> {
    return this.notify(
      env,
      "notify order_rejected",
      `order ${env.data.orderId}: rejected (${env.data.reason}) → notify ${env.data.customerId}`,
    );
  }

  @EventPattern(SUPPORT_TICKET_CREATED)
  onSupportTicket(@Payload() env: MessageEnvelope<SupportTicketCreatedEvent>): Promise<void> {
    return this.notify(
      env,
      "notify support_ticket",
      `support ticket ${env.data.ticketId} from ${env.data.customerId}: "${env.data.subject}"`,
    );
  }

  private notify(env: MessageEnvelope<unknown>, label: string, message: string): Promise<void> {
    return runWithTraceparent(env.traceparent, label, () => {
      this.logger.log(message);
      return Promise.resolve();
    });
  }
}

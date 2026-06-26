import { Controller } from "@nestjs/common";
import { EventPattern, Payload } from "@nestjs/microservices";
import { OrderEvent } from "@hotdrop/contracts";
import { runWithTraceparent } from "@hotdrop/telemetry";
import type { OrderStatusChangedEvent } from "@hotdrop/contracts";
import type { MessageEnvelope } from "@hotdrop/messaging";
import { TrackingGateway } from "./tracking.gateway";

// Bridges Kafka → WebSockets: consumes OrderStatusChanged on the gateway consumer group and
// pushes it to the order's socket room (continuing the saga trace). Kafka consumers in
// @nestjs/microservices auto-commit, so there is no manual ack.
@Controller()
export class StatusConsumer {
  constructor(private readonly tracking: TrackingGateway) {}

  @EventPattern(OrderEvent.StatusChanged)
  async onStatusChanged(@Payload() env: MessageEnvelope<OrderStatusChangedEvent>): Promise<void> {
    await runWithTraceparent(env.traceparent, "gateway push_status", () => {
      this.tracking.emitStatus(env.data);
      return Promise.resolve();
    });
  }
}

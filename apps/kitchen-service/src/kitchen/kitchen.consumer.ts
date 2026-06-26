import { Controller } from "@nestjs/common";
import { EventPattern, Payload } from "@nestjs/microservices";
import { SagaCommand } from "@hotdrop/contracts";
import { runWithTraceparent } from "@hotdrop/telemetry";
import type {
  AcceptOrderCommand,
  ReleasePortionsCommand,
  ReservePortionsCommand,
} from "@hotdrop/contracts";
import type { MessageEnvelope } from "@hotdrop/messaging";
import { KitchenService } from "./kitchen.service";

// Kitchen reacts to the process manager's commands. Forward: reserve on ReservePortions,
// accept on AcceptOrder. Compensation: release on ReleasePortions. Each handler continues the
// saga trace (env.traceparent); the service dedupes by env.messageId and keys results by orderId.
@Controller()
export class KitchenConsumer {
  constructor(private readonly kitchen: KitchenService) {}

  @EventPattern(SagaCommand.ReservePortions)
  onReservePortions(@Payload() env: MessageEnvelope<ReservePortionsCommand>): Promise<void> {
    return runWithTraceparent(env.traceparent, "kitchen reserve_portions", () =>
      this.kitchen.reservePortions(env.messageId, env.data),
    );
  }

  @EventPattern(SagaCommand.AcceptOrder)
  onAcceptOrder(@Payload() env: MessageEnvelope<AcceptOrderCommand>): Promise<void> {
    return runWithTraceparent(env.traceparent, "kitchen accept_order", () =>
      this.kitchen.acceptOrder(env.messageId, env.data.orderId),
    );
  }

  @EventPattern(SagaCommand.ReleasePortions)
  onReleasePortions(@Payload() env: MessageEnvelope<ReleasePortionsCommand>): Promise<void> {
    return runWithTraceparent(env.traceparent, "kitchen release_portions", () =>
      this.kitchen.releasePortions(env.messageId, env.data.orderId),
    );
  }
}

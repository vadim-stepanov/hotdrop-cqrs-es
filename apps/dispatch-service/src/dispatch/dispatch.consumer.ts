import { Controller } from "@nestjs/common";
import { EventPattern, Payload } from "@nestjs/microservices";
import { SagaCommand } from "@hotdrop/contracts";
import { runWithTraceparent } from "@hotdrop/telemetry";
import type { AssignCourierCommand, UnassignCourierCommand } from "@hotdrop/contracts";
import type { MessageEnvelope } from "@hotdrop/messaging";
import { DispatchService } from "./dispatch.service";

// Dispatch reacts to the process manager's commands: assign a courier on AssignCourier,
// release it on UnassignCourier (compensation). Delivery then completes on the emulator's own
// timer (DeliveryCompleted) — no further inbound command.
@Controller()
export class DispatchConsumer {
  constructor(private readonly dispatch: DispatchService) {}

  @EventPattern(SagaCommand.AssignCourier)
  onAssignCourier(@Payload() env: MessageEnvelope<AssignCourierCommand>): Promise<void> {
    return runWithTraceparent(env.traceparent, "dispatch assign_courier", () =>
      this.dispatch.assignCourier(env.messageId, env.data.orderId),
    );
  }

  @EventPattern(SagaCommand.UnassignCourier)
  onUnassignCourier(@Payload() env: MessageEnvelope<UnassignCourierCommand>): Promise<void> {
    return runWithTraceparent(env.traceparent, "dispatch unassign_courier", () =>
      this.dispatch.unassignCourier(env.messageId, env.data.orderId),
    );
  }
}

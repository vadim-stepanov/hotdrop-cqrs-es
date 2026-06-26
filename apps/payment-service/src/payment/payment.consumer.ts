import { Controller } from "@nestjs/common";
import { EventPattern, Payload } from "@nestjs/microservices";
import { SagaCommand } from "@hotdrop/contracts";
import { runWithTraceparent } from "@hotdrop/telemetry";
import type {
  AuthorizePaymentCommand,
  CapturePaymentCommand,
  VoidPaymentCommand,
} from "@hotdrop/contracts";
import type { MessageEnvelope } from "@hotdrop/messaging";
import { PaymentService } from "./payment.service";

// Payment reacts to the process manager's commands. Forward: authorize on AuthorizePayment,
// capture on CapturePayment. Compensation: void the hold on VoidPayment.
@Controller()
export class PaymentConsumer {
  constructor(private readonly payment: PaymentService) {}

  @EventPattern(SagaCommand.AuthorizePayment)
  onAuthorizePayment(@Payload() env: MessageEnvelope<AuthorizePaymentCommand>): Promise<void> {
    return runWithTraceparent(env.traceparent, "payment authorize", () =>
      this.payment.authorize(env.messageId, env.data),
    );
  }

  @EventPattern(SagaCommand.CapturePayment)
  onCapturePayment(@Payload() env: MessageEnvelope<CapturePaymentCommand>): Promise<void> {
    return runWithTraceparent(env.traceparent, "payment capture", () =>
      this.payment.capture(env.messageId, env.data.orderId),
    );
  }

  @EventPattern(SagaCommand.VoidPayment)
  onVoidPayment(@Payload() env: MessageEnvelope<VoidPaymentCommand>): Promise<void> {
    return runWithTraceparent(env.traceparent, "payment void", () =>
      this.payment.voidPayment(env.messageId, env.data.orderId),
    );
  }
}

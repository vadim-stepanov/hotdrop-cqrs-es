import { Inject, Injectable, OnApplicationBootstrap } from "@nestjs/common";
import { ClientKafka } from "@nestjs/microservices";
import { firstValueFrom } from "rxjs";
import { createOutboxMessage, type MessageEnvelope } from "@hotdrop/messaging";
import { KAFKA_PRODUCER } from "./kafka.constants";
import type { SagaAction } from "./order.aggregate";

// Sends the process manager's saga commands to the CRUD participants over Kafka. The messageId
// is DETERMINISTIC (`${orderId}:${command}`): each step happens once per order, so a command
// re-decided on replay carries the same id and is deduped by the participant's inbox. This is
// what lets the order context skip an outbox — reliability comes from the ES subscription +
// idempotent participants, not a transactional outbox.
@Injectable()
export class SagaDispatcher implements OnApplicationBootstrap {
  constructor(@Inject(KAFKA_PRODUCER) private readonly kafka: ClientKafka) {}

  async onApplicationBootstrap(): Promise<void> {
    await this.kafka.connect();
  }

  async dispatch(action: SagaAction): Promise<void> {
    const { orderId } = action.payload;
    const envelope: MessageEnvelope = {
      messageId: `${orderId}:${action.command}`,
      data: action.payload,
      traceparent: createOutboxMessage(action.command, action.payload).traceparent,
    };
    await firstValueFrom(this.kafka.emit(action.command, { key: orderId, value: envelope }), {
      defaultValue: undefined,
    });
  }
}

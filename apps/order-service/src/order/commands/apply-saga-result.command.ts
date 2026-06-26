import { CommandHandler, ICommandHandler } from "@nestjs/cqrs";
import { WrongExpectedVersionError } from "@eventstore/db-client";
import { canApply } from "../order.aggregate";
import { OrderRepository } from "../order.repository";
import type { OrderEvent } from "../order.events";

export class ApplySagaResultCommand {
  constructor(
    public readonly orderId: string,
    public readonly event: OrderEvent,
  ) {}
}

// Applies a saga RESULT (from a CRUD participant, off Kafka) to the event-sourced aggregate.
// `canApply` guards ordering/duplication; the optimistic-concurrency append is the second line
// of defence — if a concurrent append landed first, reload and re-check the guard. Together they
// give idempotent, at-least-once result handling without an inbox table. No
// inline projection here: the read model catches up via the projector's subscription (eventual).
@CommandHandler(ApplySagaResultCommand)
export class ApplySagaResultHandler implements ICommandHandler<ApplySagaResultCommand, void> {
  constructor(private readonly repo: OrderRepository) {}

  async execute({ orderId, event }: ApplySagaResultCommand): Promise<void> {
    for (let attempt = 0; attempt < 2; attempt += 1) {
      const { state, revision } = await this.repo.load(orderId);
      if (!canApply(state, event.type)) {
        return;
      }
      try {
        await this.repo.append(orderId, [event], revision);
        return;
      } catch (error) {
        if (error instanceof WrongExpectedVersionError) {
          continue;
        }
        throw error;
      }
    }
  }
}

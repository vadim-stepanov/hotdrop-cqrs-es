import {
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnModuleDestroy,
} from "@nestjs/common";
import {
  EventStoreDBClient,
  START,
  excludeSystemEvents,
  type AllStreamResolvedEvent,
  type AllStreamSubscription,
} from "@eventstore/db-client";
import { runWithTraceparent } from "@hotdrop/telemetry";
import { CheckpointStore } from "../read-model/checkpoint.store";
import { EVENT_STORE } from "../eventstore/eventstore.module";
import { decide } from "./order.aggregate";
import { OrderRepository } from "./order.repository";
import { SagaDispatcher } from "./saga.dispatcher";

const CHECKPOINT = "process-manager";
const STREAM_PREFIX = "order-";

// The saga's process manager. It subscribes to the order streams; on each new event it rebuilds
// the aggregate and asks `decide` for the next saga command(s), which it dispatches to the CRUD
// participants over Kafka. The order's event stream IS the saga state — there is no SagaInstance
// table. Re-deciding the same state is safe: commands carry a deterministic id, so
// replays and re-emissions are deduped by the participants' inboxes.
@Injectable()
export class ProcessManager implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(ProcessManager.name);
  private subscription?: AllStreamSubscription;
  private stopped = false;

  constructor(
    @Inject(EVENT_STORE) private readonly client: EventStoreDBClient,
    private readonly repo: OrderRepository,
    private readonly dispatcher: SagaDispatcher,
    private readonly checkpoints: CheckpointStore,
  ) {}

  onApplicationBootstrap(): void {
    void this.run();
  }

  onModuleDestroy(): void {
    this.stopped = true;
    this.subscription?.unsubscribe();
  }

  private async run(): Promise<void> {
    const checkpoint = await this.checkpoints.load(CHECKPOINT);
    this.subscription = this.client.subscribeToAll({
      fromPosition: checkpoint ? { commit: checkpoint.commit, prepare: checkpoint.prepare } : START,
      filter: excludeSystemEvents(),
    });
    try {
      for await (const resolved of this.subscription) {
        if (this.stopped) {
          break;
        }
        await this.handle(resolved);
      }
    } catch (error) {
      if (!this.stopped) {
        this.logger.error(
          "process-manager subscription failed",
          error instanceof Error ? error.stack : String(error),
        );
      }
    }
  }

  private async handle(resolved: AllStreamResolvedEvent): Promise<void> {
    const event = resolved.event;
    if (!event || !event.streamId.startsWith(STREAM_PREFIX)) {
      return;
    }
    const orderId = event.streamId.slice(STREAM_PREFIX.length);
    const traceparent = OrderRepository.traceparentOf(event.metadata);
    try {
      await runWithTraceparent(traceparent, `saga decide ${event.type}`, async () => {
        const { state } = await this.repo.load(orderId);
        for (const action of decide(state)) {
          await this.dispatcher.dispatch(action);
        }
      });
    } catch (error) {
      this.logger.error(
        `process-manager step failed for ${orderId} (${event.type})`,
        error instanceof Error ? error.stack : String(error),
      );
    }
    if (event.position) {
      await this.checkpoints.save(CHECKPOINT, event.position);
    }
  }
}

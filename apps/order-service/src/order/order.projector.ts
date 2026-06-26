import {
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  OnModuleDestroy,
} from "@nestjs/common";
import { ClientKafka } from "@nestjs/microservices";
import {
  EventStoreDBClient,
  START,
  excludeSystemEvents,
  type AllStreamResolvedEvent,
  type AllStreamSubscription,
  type RecordedEvent,
} from "@eventstore/db-client";
import { firstValueFrom } from "rxjs";
import { OrderEvent as Tracking, OrderStatus } from "@hotdrop/contracts";
import { createOutboxMessage, type MessageEnvelope } from "@hotdrop/messaging";
import { runWithTraceparent } from "@hotdrop/telemetry";
import { CheckpointStore } from "../read-model/checkpoint.store";
import { OrderReadRepository } from "../read-model/order-read.repository";
import { EVENT_STORE } from "../eventstore/eventstore.module";
import { KAFKA_PRODUCER } from "./kafka.constants";
import { OrderRepository, orderStreamName } from "./order.repository";
import type { OrderPlacedData } from "./order.events";

const CHECKPOINT = "projector";
const STREAM_PREFIX = "order-";

// Map a stream event type → the read-model status and (optional) milestone notification event.
// Events not listed (compensation acks: PortionsReleased / PaymentVoided / CourierUnassigned)
// do not change the visible status, so they are skipped.
const TRANSITIONS: Record<string, { status: OrderStatus; milestone?: string }> = {
  PortionsReserved: { status: OrderStatus.PORTIONS_RESERVED },
  PaymentAuthorized: { status: OrderStatus.PAYMENT_AUTHORIZED },
  OrderAccepted: { status: OrderStatus.ACCEPTED, milestone: Tracking.Confirmed },
  CourierAssigned: { status: OrderStatus.COURIER_ASSIGNED },
  DeliveryCompleted: { status: OrderStatus.DELIVERED },
  PaymentCaptured: { status: OrderStatus.COMPLETED, milestone: Tracking.Completed },
  PortionsSoldOut: { status: OrderStatus.REJECTED, milestone: Tracking.Rejected },
  PaymentDeclined: { status: OrderStatus.CANCELLED, milestone: Tracking.Cancelled },
  OrderRejectedByKitchen: { status: OrderStatus.CANCELLED, milestone: Tracking.Cancelled },
  NoCourierAvailable: { status: OrderStatus.CANCELLED, milestone: Tracking.Cancelled },
  OrderCancellationRequested: { status: OrderStatus.CANCELLED, milestone: Tracking.Cancelled },
};

// The CQRS read-side projector: a catch-up subscription over the order streams that builds the
// MongoDB read model and (best-effort) publishes OrderStatusChanged + milestone events to Kafka
// for the gateway's WebSocket tracking and notifications. Reliability comes from the persisted
// checkpoint; the read model is the source of truth for tracking, so the Kafka
// publish needs no outbox. Idempotent: replays re-apply the same upserts and skip unchanged docs.
@Injectable()
export class OrderProjector implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(OrderProjector.name);
  private subscription?: AllStreamSubscription;
  private stopped = false;

  constructor(
    @Inject(EVENT_STORE) private readonly client: EventStoreDBClient,
    @Inject(KAFKA_PRODUCER) private readonly kafka: ClientKafka,
    private readonly read: OrderReadRepository,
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
    await this.kafka.connect();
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
          "projector subscription failed",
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
      await runWithTraceparent(traceparent, `project ${event.type}`, () =>
        this.project(orderId, event),
      );
    } catch (error) {
      this.logger.error(
        `projection failed for ${orderStreamName(orderId)} (${event.type})`,
        error instanceof Error ? error.stack : String(error),
      );
    }
    if (event.position) {
      await this.checkpoints.save(CHECKPOINT, event.position);
    }
  }

  private async project(orderId: string, event: RecordedEvent): Promise<void> {
    if (event.type === "OrderPlaced") {
      const data = event.data as unknown as OrderPlacedData;
      await this.read.projectPlaced(orderId, {
        customerId: data.customerId,
        deliveryAddress: data.deliveryAddress,
        totalCents: data.totalCents,
        lines: data.lines,
        status: OrderStatus.PLACED,
      });
      return;
    }
    const transition = TRANSITIONS[event.type];
    if (!transition) {
      return;
    }
    const applied = await this.read.projectStatus(orderId, transition.status, Number(event.revision));
    if (!applied) {
      return;
    }
    const view = await this.read.get(orderId);
    if (!view) {
      return;
    }
    await this.emit(Tracking.StatusChanged, orderId, {
      orderId,
      customerId: view.customerId,
      status: transition.status,
    });
    if (transition.milestone) {
      const reason = (event.data as { reason?: string }).reason;
      await this.emit(transition.milestone, orderId, {
        orderId,
        customerId: view.customerId,
        ...(reason !== undefined ? { reason } : {}),
      });
    }
  }

  // Best-effort publish for tracking/notifications (no outbox — the read model already holds the
  // truth; a missed push is recovered by a re-GET).
  private async emit(topic: string, orderId: string, payload: unknown): Promise<void> {
    const envelope: MessageEnvelope = {
      messageId: createOutboxMessage(topic, payload).id,
      data: payload,
      traceparent: createOutboxMessage(topic, payload).traceparent,
    };
    try {
      await firstValueFrom(this.kafka.emit(topic, { key: orderId, value: envelope }), {
        defaultValue: undefined,
      });
    } catch (error) {
      this.logger.warn(`tracking emit failed (${topic}): ${String(error)}`);
    }
  }
}

import { Module } from "@nestjs/common";
import { CqrsModule } from "@nestjs/cqrs";
import { ClientsModule, Transport } from "@nestjs/microservices";
import { AppConfigService } from "../config/config.service";
import { CheckpointStore } from "../read-model/checkpoint.store";
import { OrderReadRepository } from "../read-model/order-read.repository";
import { ApplySagaResultHandler } from "./commands/apply-saga-result.command";
import { CancelOrderHandler } from "./commands/cancel-order.command";
import { PlaceOrderHandler } from "./commands/place-order.command";
import { KAFKA_PRODUCER } from "./kafka.constants";
import { OrderGrpcController } from "./order.grpc.controller";
import { OrderProjector } from "./order.projector";
import { OrderRepository } from "./order.repository";
import { ProcessManager } from "./process-manager";
import { GetOrderHandler, ListOrdersHandler } from "./queries/order.queries";
import { ResultsConsumer } from "./results.consumer";
import { SagaDispatcher } from "./saga.dispatcher";

const commandHandlers = [PlaceOrderHandler, CancelOrderHandler, ApplySagaResultHandler];
const queryHandlers = [GetOrderHandler, ListOrdersHandler];

// The event-sourced Order context: CQRS buses (@nestjs/cqrs), the EventStoreDB aggregate
// repository, the MongoDB read model, the process-manager saga, and the read-side projector.
// The gRPC controller is the synchronous edge; ResultsConsumer is the Kafka inbound from the
// CRUD participants; SagaDispatcher is the Kafka outbound (process-manager commands + tracking).
@Module({
  imports: [
    CqrsModule,
    ClientsModule.registerAsync([
      {
        name: KAFKA_PRODUCER,
        inject: [AppConfigService],
        useFactory: (config: AppConfigService) => ({
          transport: Transport.KAFKA,
          options: {
            client: { clientId: "order-service-producer", brokers: config.kafkaBrokers },
          },
        }),
      },
    ]),
  ],
  controllers: [OrderGrpcController, ResultsConsumer],
  providers: [
    OrderRepository,
    OrderReadRepository,
    CheckpointStore,
    SagaDispatcher,
    ProcessManager,
    OrderProjector,
    ...commandHandlers,
    ...queryHandlers,
  ],
})
export class OrderModule {}

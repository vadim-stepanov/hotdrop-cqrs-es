import { Global, Module } from "@nestjs/common";
import { ClientsModule, Transport } from "@nestjs/microservices";
import { InboxGuard } from "@hotdrop/messaging";
import { AppConfigService } from "../config/config.service";
import { EVENT_BUS } from "./messaging.constants";
import { OutboxRelayRunner } from "./outbox-relay.runner";
import { PrismaInboxStore } from "./prisma-inbox.store";
import { PrismaOutboxStore } from "./prisma-outbox.store";

// Outbound transport: a Kafka ClientProxy (producer-only) plus the outbox relay that
// publishes from it. Inbound idempotency is provided by InboxGuard (backed by the Prisma
// inbox adapter). Event reactors (later steps) write to the outbox in their own
// transaction; the relay does the actual publishing, keyed by orderId.
@Global()
@Module({
  imports: [
    ClientsModule.registerAsync([
      {
        name: EVENT_BUS,
        inject: [AppConfigService],
        useFactory: (config: AppConfigService) => ({
          transport: Transport.KAFKA,
          options: {
            client: { clientId: "dispatch-service-producer", brokers: config.kafkaBrokers },
            producerOnlyMode: true,
          },
        }),
      },
    ]),
  ],
  providers: [
    PrismaOutboxStore,
    PrismaInboxStore,
    OutboxRelayRunner,
    {
      provide: InboxGuard,
      useFactory: (store: PrismaInboxStore) => new InboxGuard(store),
      inject: [PrismaInboxStore],
    },
  ],
  exports: [InboxGuard],
})
export class MessagingModule {}

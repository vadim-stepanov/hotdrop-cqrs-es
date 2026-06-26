import { Global, Module } from "@nestjs/common";
import { EventStoreDBClient } from "@eventstore/db-client";
import { AppConfigService } from "../config/config.service";

// The order's write store. EventStoreDB (a.k.a. KurrentDB) is the source of truth for the
// Order aggregate — commands append events to the order's stream, the aggregate is rebuilt by
// replaying them, and catch-up subscriptions feed the read-model projector and the process
// manager (the event store, not an outbox, gives reliable delivery here).
export const EVENT_STORE = Symbol("EVENT_STORE");

@Global()
@Module({
  providers: [
    {
      provide: EVENT_STORE,
      inject: [AppConfigService],
      useFactory: (config: AppConfigService): EventStoreDBClient =>
        EventStoreDBClient.connectionString(config.eventStoreUrl),
    },
  ],
  exports: [EVENT_STORE],
})
export class EventStoreModule {}

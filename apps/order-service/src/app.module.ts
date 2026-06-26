import { Module } from "@nestjs/common";
import { ConfigModule } from "./config/config.module";
import { EventStoreModule } from "./eventstore/eventstore.module";
import { HealthModule } from "./health/health.module";
import { MongoModule } from "./read-model/mongo.module";
import { OrderModule } from "./order/order.module";

// order-service is event-sourced: EventStoreDB is the write store, MongoDB holds the read
// models — there is no Postgres here.
@Module({
  imports: [ConfigModule, EventStoreModule, MongoModule, OrderModule, HealthModule],
})
export class AppModule {}

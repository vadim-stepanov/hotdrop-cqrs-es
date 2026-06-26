import { Module } from "@nestjs/common";
import { KitchenConsumer } from "./kitchen.consumer";
import { KitchenQueryController } from "./kitchen-query.controller";
import { KitchenQueryService } from "./kitchen-query.service";
import { KitchenService } from "./kitchen.service";
import { ReservationSweeper } from "./reservation.sweeper";

// Drops + portion inventory (contention) + gRPC read surface + the Kafka event reactor
// (reserve/accept/release) and the TTL sweeper.
@Module({
  controllers: [KitchenQueryController, KitchenConsumer],
  providers: [KitchenService, KitchenQueryService, ReservationSweeper],
})
export class KitchenModule {}

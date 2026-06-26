import { Module } from "@nestjs/common";
import { DispatchConsumer } from "./dispatch.consumer";
import { DispatchService } from "./dispatch.service";

// Emulated gig dispatch + its Kafka event reactor (assign courier on OrderAccepted).
@Module({
  controllers: [DispatchConsumer],
  providers: [DispatchService],
})
export class DispatchModule {}

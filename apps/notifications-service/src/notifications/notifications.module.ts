import { Module } from "@nestjs/common";
import { NotificationsConsumer } from "./notifications.consumer";

// Pure event reactor (emulated, logs): the gateway-facing milestone events + support tickets.
@Module({
  controllers: [NotificationsConsumer],
})
export class NotificationsModule {}

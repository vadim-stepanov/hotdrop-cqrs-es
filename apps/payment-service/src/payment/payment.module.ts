import { Module } from "@nestjs/common";
import { PaymentConsumer } from "./payment.consumer";
import { PaymentService } from "./payment.service";

// Emulated payment gateway + its Kafka event reactor (authorize / capture / void).
@Module({
  controllers: [PaymentConsumer],
  providers: [PaymentService],
})
export class PaymentModule {}

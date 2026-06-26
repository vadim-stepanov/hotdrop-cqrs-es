import { Injectable } from "@nestjs/common";
import { Env, validateEnv } from "./env.schema";

@Injectable()
export class AppConfigService {
  readonly env: Env;

  constructor() {
    this.env = validateEnv(process.env);
  }

  get port(): number {
    return this.env.KITCHEN_PORT;
  }

  get databaseUrl(): string {
    return this.env.KITCHEN_DATABASE_URL;
  }

  get kafkaBrokers(): string[] {
    return this.env.KAFKA_BROKERS.split(",").map((b) => b.trim());
  }

  get grpcUrl(): string {
    return this.env.KITCHEN_GRPC_URL;
  }

  get portionReservationTtlSeconds(): number {
    return this.env.PORTION_RESERVATION_TTL_SECONDS;
  }

  get kitchenRejectRate(): number {
    return this.env.KITCHEN_REJECT_RATE;
  }

  get isProduction(): boolean {
    return this.env.NODE_ENV === "production";
  }
}

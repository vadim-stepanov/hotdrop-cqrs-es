import { Injectable } from "@nestjs/common";
import { Env, validateEnv } from "./env.schema";

@Injectable()
export class AppConfigService {
  readonly env: Env;

  constructor() {
    this.env = validateEnv(process.env);
  }

  get port(): number {
    return this.env.ORDER_PORT;
  }

  get grpcUrl(): string {
    return this.env.ORDER_GRPC_URL;
  }

  get kafkaBrokers(): string[] {
    return this.env.KAFKA_BROKERS.split(",").map((b) => b.trim());
  }

  get eventStoreUrl(): string {
    return this.env.EVENTSTORE_URL;
  }

  get mongoUrl(): string {
    return this.env.MONGO_URL;
  }

  get mongoDb(): string {
    return this.env.MONGO_DB;
  }

  get isProduction(): boolean {
    return this.env.NODE_ENV === "production";
  }
}

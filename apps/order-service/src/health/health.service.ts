import { Inject, Injectable } from "@nestjs/common";
import type { Db } from "mongodb";
import { READ_DB } from "../read-model/mongo.module";

export interface HealthStatus {
  status: "ok" | "degraded";
  readModel: "up" | "down";
  uptime: number;
}

// order-service has no Postgres; its readiness hinges on the MongoDB read model (the write
// store, EventStoreDB, is exercised by the gRPC/Kafka paths). A simple ping keeps the probe cheap.
@Injectable()
export class HealthService {
  constructor(@Inject(READ_DB) private readonly db: Db) {}

  async check(): Promise<HealthStatus> {
    const readModel = await this.pingReadModel();
    return {
      status: readModel === "up" ? "ok" : "degraded",
      readModel,
      uptime: Math.floor(process.uptime()),
    };
  }

  private async pingReadModel(): Promise<"up" | "down"> {
    try {
      await this.db.command({ ping: 1 });
      return "up";
    } catch {
      return "down";
    }
  }
}

import { Global, Inject, Module, OnApplicationShutdown } from "@nestjs/common";
import { Db, MongoClient } from "mongodb";
import { AppConfigService } from "../config/config.service";

// The CQRS read side. MongoDB holds the denormalized read models projected from the order's
// event stream (order status/history) — served to the gateway's reads + WebSocket tracking.
export const MONGO_CLIENT = Symbol("MONGO_CLIENT");
export const READ_DB = Symbol("READ_DB");

@Global()
@Module({
  providers: [
    {
      provide: MONGO_CLIENT,
      inject: [AppConfigService],
      useFactory: async (config: AppConfigService): Promise<MongoClient> => {
        const client = new MongoClient(config.mongoUrl);
        await client.connect();
        return client;
      },
    },
    {
      provide: READ_DB,
      inject: [MONGO_CLIENT, AppConfigService],
      useFactory: (client: MongoClient, config: AppConfigService): Db => client.db(config.mongoDb),
    },
  ],
  exports: [READ_DB],
})
export class MongoModule implements OnApplicationShutdown {
  constructor(@Inject(MONGO_CLIENT) private readonly client: MongoClient) {}

  async onApplicationShutdown(): Promise<void> {
    await this.client.close();
  }
}

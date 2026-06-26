import { z } from "zod";

// order-service is event-sourced: its write store is EventStoreDB and its read models live in
// MongoDB — it has NO Postgres database. It reads its port, gRPC bind URL, the
// shared Kafka brokers (process-manager commands + participant results), and the ES/Mongo URLs.
export const envSchema = z.object({
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  ORDER_PORT: z.coerce.number().int().positive().default(4201),
  ORDER_GRPC_URL: z.string().default("localhost:5201"),
  KAFKA_BROKERS: z.string().min(1).default("localhost:9094"),
  EVENTSTORE_URL: z.string().min(1).default("esdb://localhost:2114?tls=false"),
  MONGO_URL: z.string().min(1).default("mongodb://localhost:27018"),
  MONGO_DB: z.string().min(1).default("hotdrop_read"),
});

export type Env = z.infer<typeof envSchema>;

export function validateEnv(source: NodeJS.ProcessEnv): Env {
  const result = envSchema.safeParse(source);
  if (!result.success) {
    const issues = result.error.issues
      .map((issue) => `  - ${issue.path.join(".") || "(root)"}: ${issue.message}`)
      .join("\n");
    throw new Error(`Invalid environment configuration:\n${issues}`);
  }
  return result.data;
}

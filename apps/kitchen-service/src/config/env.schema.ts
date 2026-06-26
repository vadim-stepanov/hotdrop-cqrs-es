import { z } from "zod";

// The single root .env carries every service's vars (prefixed). This service reads its
// own port, database URL, gRPC bind URL, and the shared Kafka brokers.
export const envSchema = z.object({
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  KITCHEN_PORT: z.coerce.number().int().positive().default(4102),
  KITCHEN_DATABASE_URL: z.string().min(1),
  KAFKA_BROKERS: z.string().min(1).default("localhost:9092"),
  KITCHEN_GRPC_URL: z.string().default("localhost:5102"),
  PORTION_RESERVATION_TTL_SECONDS: z.coerce.number().int().positive().default(600),
  // Emulated chef rejection after payment — exercises the kitchen-reject
  // compensation (void + release). Default 0: the kitchen always accepts.
  KITCHEN_REJECT_RATE: z.coerce.number().min(0).max(1).default(0),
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

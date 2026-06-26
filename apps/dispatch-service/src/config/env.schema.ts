import { z } from "zod";

// The single root .env carries every service's vars (prefixed). This service reads its
// own port, database URL, and the shared Kafka brokers.
export const envSchema = z.object({
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  DISPATCH_PORT: z.coerce.number().int().positive().default(4104),
  DISPATCH_DATABASE_URL: z.string().min(1),
  KAFKA_BROKERS: z.string().min(1).default("localhost:9092"),
  // Emulator knobs: probability [0,1] a courier declines an offer + simulated latency.
  COURIER_DECLINE_RATE: z.coerce.number().min(0).max(1).default(0),
  COURIER_LATENCY_MS: z.coerce.number().int().min(0).default(0),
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

import { z } from "zod";

// The single root .env carries every service's vars (prefixed). This service reads its
// own port and the shared Kafka brokers (no DB — it is a pure event reactor).
export const envSchema = z.object({
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  NOTIFICATIONS_PORT: z.coerce.number().int().positive().default(4106),
  KAFKA_BROKERS: z.string().min(1).default("localhost:9092"),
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

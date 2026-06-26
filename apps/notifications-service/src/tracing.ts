import { startTracing } from "@hotdrop/telemetry";

// Loads the OTLP endpoint from the env (load-env runs first), then registers instrumentation
// before any instrumented library is imported (see main.ts import order).
startTracing("hotdrop-notifications");

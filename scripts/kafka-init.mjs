// Provision the cross-service Kafka topics: the process-manager COMMANDS, the participant
// RESULT events, and the tracking/notification + support events. Consumers start before any
// producer has emitted, so a consumer subscribing to a missing topic surfaces
// UNKNOWN_TOPIC_OR_PARTITION (and can crash the service) — we create every topic up front.
// The topic list is derived from @hotdrop/contracts (single source of truth), and topics are
// created INSIDE the kafka container (so `localhost:9092` is the broker regardless of the
// advertised listener).
//
// Run after `docker compose up -d` and before `pnpm dev`:  pnpm kafka:init
import { execFileSync } from "node:child_process";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);

let contracts;
try {
  contracts = require("../packages/contracts/dist/index.js");
} catch {
  console.error("Build @hotdrop/contracts first (pnpm build) — dist not found.");
  process.exit(1);
}

const { SagaCommand, SagaResult, OrderEvent, SUPPORT_TICKET_CREATED } = contracts;
const topics = [
  ...new Set([
    ...Object.values(SagaCommand),
    ...Object.values(SagaResult),
    ...Object.values(OrderEvent),
    SUPPORT_TICKET_CREATED,
  ]),
];

const partitions = process.env.KAFKA_TOPIC_PARTITIONS ?? "3";

for (const topic of topics) {
  execFileSync(
    "docker",
    [
      "compose", "exec", "-T", "kafka",
      "/opt/kafka/bin/kafka-topics.sh",
      "--bootstrap-server", "localhost:9092",
      "--create", "--if-not-exists",
      "--topic", topic,
      "--partitions", partitions,
      "--replication-factor", "1",
    ],
    { stdio: ["ignore", "ignore", "inherit"] },
  );
}

console.log(`✔ ensured ${topics.length} Kafka topics (${partitions} partitions each)`);

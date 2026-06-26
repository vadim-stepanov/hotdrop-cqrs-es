// Kafka topology. There is no exchange and no queues — the topic IS the command/event name
// (see SagaCommand / SagaResult / OrderEvent). Producers publish with the partition key =
// orderId, so all messages of one order stay ordered within a topic; saga steps stay ordered
// across topics by causality (a step's result can't precede the command that caused it).
//
// Each service consumes as its own consumer group: every message is delivered once per group,
// and a group can scale to multiple instances without double-processing.

export const ConsumerGroup = {
  Order: "order-service",
  Kitchen: "kitchen-service",
  Payment: "payment-service",
  Dispatch: "dispatch-service",
  Ratings: "ratings-service",
  Notifications: "notifications-service",
  Gateway: "gateway",
} as const;
export type ConsumerGroup = (typeof ConsumerGroup)[keyof typeof ConsumerGroup];

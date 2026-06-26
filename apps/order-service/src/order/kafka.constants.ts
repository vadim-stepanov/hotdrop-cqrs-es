// Injection token for the Kafka producer client (process-manager commands + tracking events).
// order-service consumes participant results via the hybrid app's Kafka microservice server,
// and PRODUCES through this separate client.
export const KAFKA_PRODUCER = Symbol("KAFKA_PRODUCER");

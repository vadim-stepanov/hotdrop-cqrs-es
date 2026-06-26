// @hotdrop/contracts — the shared kernel for the CQRS + Event Sourcing split: cross-service
// enums, Kafka topology (consumer groups), the saga COMMANDS the process manager sends to the
// CRUD participants and the RESULT events they send back, plus tracking/notification + support
// event schemas, and the gRPC .proto for the synchronous edge. Pure TS, no infrastructure.
//
// The order aggregate's OWN domain events (its EventStoreDB stream) are NOT here — they live
// inside order-service, the only context that reads/writes the event store.
export * from "./enums";
export * from "./messaging/topology";
export * from "./messaging/saga.commands";
export * from "./messaging/saga.results";
export * from "./events/order.events";
export * from "./events/support.events";

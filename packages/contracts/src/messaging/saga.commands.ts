// Saga COMMANDS — "do X" directives the process manager sends to the CRUD participants over
// Kafka. The order is event-sourced, and a process manager driven by the order's event stream
// issues the next step as a command to each participant.
//
// The command-name string doubles as the Kafka topic (one topic per command type). The
// partition key is orderId, so a single order's commands stay ordered within a topic. The
// process manager carries the order context (read from the aggregate) into each command, so
// participants need no synchronous cross-service reads.

export const SagaCommand = {
  // forward steps
  ReservePortions: "kitchen.cmd.reserve_portions",
  AuthorizePayment: "payment.cmd.authorize",
  AcceptOrder: "kitchen.cmd.accept_order",
  AssignCourier: "dispatch.cmd.assign_courier",
  CapturePayment: "payment.cmd.capture",

  // compensations (reverse, owner-idempotent by orderId)
  ReleasePortions: "kitchen.cmd.release_portions",
  VoidPayment: "payment.cmd.void",
  UnassignCourier: "dispatch.cmd.unassign_courier",
} as const;
export type SagaCommand = (typeof SagaCommand)[keyof typeof SagaCommand];

export interface CommandLineRef {
  dropId: string;
  qty: number;
}

/** Kitchen reserves portions for the order (the saga's first failable step). */
export interface ReservePortionsCommand {
  orderId: string;
  deliveryAddress: string;
  lines: CommandLineRef[];
}

/** Payment authorizes a hold for the order total. */
export interface AuthorizePaymentCommand {
  orderId: string;
  customerId: string;
  amountCents: number;
}

/** Kitchen commits to cook (confirms the reservation). */
export interface AcceptOrderCommand {
  orderId: string;
}

/** Dispatch matches a gig courier and runs the delivery. */
export interface AssignCourierCommand {
  orderId: string;
  deliveryAddress: string;
}

/** Payment captures the authorized hold once the order is delivered. */
export interface CapturePaymentCommand {
  orderId: string;
}

/** Compensations: every participant finds its resource by orderId and acts idempotently. */
export interface ReleasePortionsCommand {
  orderId: string;
}
export interface VoidPaymentCommand {
  orderId: string;
}
export interface UnassignCourierCommand {
  orderId: string;
}

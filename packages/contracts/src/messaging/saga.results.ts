// Saga RESULTS — "X happened" facts the CRUD participants emit back to order-service over
// Kafka after handling a command. order-service consumes them and applies the matching event
// to the event-sourced Order aggregate (append to its EventStoreDB stream), which advances
// the process manager. Result payloads carry the participant's resource id (reservationId /
// paymentId / assignmentId) so the order stream records it for audit; compensations need only
// orderId (participants look their resource up by orderId, idempotently).
//
// The result-name string doubles as the Kafka topic; partition key = orderId.

export const SagaResult = {
  // forward acknowledgements
  PortionsReserved: "kitchen.portions_reserved",
  PaymentAuthorized: "payment.authorized",
  OrderAccepted: "kitchen.order_accepted",
  CourierAssigned: "dispatch.courier_assigned",
  DeliveryCompleted: "dispatch.delivery_completed",
  PaymentCaptured: "payment.captured",

  // failure facts (trigger compensation in the process manager)
  PortionsSoldOut: "kitchen.portions_sold_out",
  PaymentDeclined: "payment.declined",
  OrderRejectedByKitchen: "kitchen.order_rejected",
  NoCourierAvailable: "dispatch.no_courier_available",

  // compensation acknowledgements
  PortionsReleased: "kitchen.portions_released",
  PaymentVoided: "payment.voided",
  CourierUnassigned: "dispatch.courier_unassigned",
} as const;
export type SagaResult = (typeof SagaResult)[keyof typeof SagaResult];

export interface PortionsReservedResult {
  orderId: string;
  reservationId: string;
}
export interface PaymentAuthorizedResult {
  orderId: string;
  paymentId: string;
}
export interface OrderAcceptedResult {
  orderId: string;
}
export interface CourierAssignedResult {
  orderId: string;
  assignmentId: string;
}
export interface DeliveryCompletedResult {
  orderId: string;
}
export interface PaymentCapturedResult {
  orderId: string;
}

export interface PortionsSoldOutResult {
  orderId: string;
  reason: string;
}
export interface PaymentDeclinedResult {
  orderId: string;
  reason: string;
}
export interface OrderRejectedByKitchenResult {
  orderId: string;
  reason: string;
}
export interface NoCourierAvailableResult {
  orderId: string;
  reason: string;
}

export interface PortionsReleasedResult {
  orderId: string;
}
export interface PaymentVoidedResult {
  orderId: string;
}
export interface CourierUnassignedResult {
  orderId: string;
}

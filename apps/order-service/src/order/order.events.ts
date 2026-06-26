// The Order aggregate's OWN domain events — the EventStoreDB stream that is the order's source
// of truth. These are deliberately NOT in @hotdrop/contracts: only order-service
// reads or writes the event store, so the event shapes stay encapsulated here. The string
// `type` is the event type stored in the ES stream; replaying them rebuilds the aggregate.

export interface OrderLine {
  dropId: string;
  qty: number;
  unitPriceCents: number;
}

export interface OrderPlacedData {
  customerId: string;
  deliveryAddress: string;
  totalCents: number;
  lines: OrderLine[];
}
export interface PortionsReservedData {
  reservationId: string;
}
export interface PaymentAuthorizedData {
  paymentId: string;
}
export interface CourierAssignedData {
  assignmentId: string;
}
export interface ReasonData {
  reason: string;
}
type Empty = Record<string, never>;

export type OrderEvent =
  | { type: "OrderPlaced"; data: OrderPlacedData }
  | { type: "PortionsReserved"; data: PortionsReservedData }
  | { type: "PortionsSoldOut"; data: ReasonData }
  | { type: "PaymentAuthorized"; data: PaymentAuthorizedData }
  | { type: "PaymentDeclined"; data: ReasonData }
  | { type: "OrderAccepted"; data: Empty }
  | { type: "OrderRejectedByKitchen"; data: ReasonData }
  | { type: "CourierAssigned"; data: CourierAssignedData }
  | { type: "NoCourierAvailable"; data: ReasonData }
  | { type: "DeliveryCompleted"; data: Empty }
  | { type: "PaymentCaptured"; data: Empty }
  | { type: "OrderCancellationRequested"; data: ReasonData }
  | { type: "PortionsReleased"; data: Empty }
  | { type: "PaymentVoided"; data: Empty }
  | { type: "CourierUnassigned"; data: Empty };

export type OrderEventType = OrderEvent["type"];

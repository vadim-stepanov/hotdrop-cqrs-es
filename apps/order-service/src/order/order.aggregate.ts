import { OrderStatus, SagaCommand } from "@hotdrop/contracts";
import type {
  AcceptOrderCommand,
  AssignCourierCommand,
  AuthorizePaymentCommand,
  CapturePaymentCommand,
  ReleasePortionsCommand,
  ReservePortionsCommand,
  UnassignCourierCommand,
  VoidPaymentCommand,
} from "@hotdrop/contracts";
import type { OrderEvent, OrderEventType, OrderLine } from "./order.events";

// The Order aggregate as pure functions over its event stream (no mutable status row — the
// status is DERIVED by folding events). `fold` rebuilds state; `canApply`
// guards a saga RESULT before it is appended (idempotency + ordering); `decide` is the process
// manager's brain — given the current state it returns the next saga command(s) to dispatch.

export interface OrderState {
  exists: boolean;
  orderId: string;
  customerId: string;
  deliveryAddress: string;
  totalCents: number;
  lines: OrderLine[];
  status: OrderStatus;
  reservationId: string | null;
  paymentId: string | null;
  assignmentId: string | null;
  released: boolean;
  voided: boolean;
  unassigned: boolean;
}

export function initialState(orderId: string): OrderState {
  return {
    exists: false,
    orderId,
    customerId: "",
    deliveryAddress: "",
    totalCents: 0,
    lines: [],
    status: OrderStatus.PLACED,
    reservationId: null,
    paymentId: null,
    assignmentId: null,
    released: false,
    voided: false,
    unassigned: false,
  };
}

export function reduce(state: OrderState, event: OrderEvent): OrderState {
  switch (event.type) {
    case "OrderPlaced":
      return {
        ...state,
        exists: true,
        customerId: event.data.customerId,
        deliveryAddress: event.data.deliveryAddress,
        totalCents: event.data.totalCents,
        lines: event.data.lines,
        status: OrderStatus.PLACED,
      };
    case "PortionsReserved":
      return { ...state, status: OrderStatus.PORTIONS_RESERVED, reservationId: event.data.reservationId };
    case "PortionsSoldOut":
      return { ...state, status: OrderStatus.REJECTED };
    case "PaymentAuthorized":
      return { ...state, status: OrderStatus.PAYMENT_AUTHORIZED, paymentId: event.data.paymentId };
    case "PaymentDeclined":
      return { ...state, status: OrderStatus.CANCELLED };
    case "OrderAccepted":
      return { ...state, status: OrderStatus.ACCEPTED };
    case "OrderRejectedByKitchen":
      return { ...state, status: OrderStatus.CANCELLED };
    case "CourierAssigned":
      return { ...state, status: OrderStatus.COURIER_ASSIGNED, assignmentId: event.data.assignmentId };
    case "NoCourierAvailable":
      return { ...state, status: OrderStatus.CANCELLED };
    case "DeliveryCompleted":
      return { ...state, status: OrderStatus.DELIVERED };
    case "PaymentCaptured":
      return { ...state, status: OrderStatus.COMPLETED };
    case "OrderCancellationRequested":
      return { ...state, status: OrderStatus.CANCELLED };
    case "PortionsReleased":
      return { ...state, released: true };
    case "PaymentVoided":
      return { ...state, voided: true };
    case "CourierUnassigned":
      return { ...state, unassigned: true };
    default:
      return state;
  }
}

export function fold(orderId: string, events: OrderEvent[]): OrderState {
  return events.reduce(reduce, initialState(orderId));
}

// Customer cancellation is allowed only before the kitchen starts cooking.
const CANCELLABLE = new Set<OrderStatus>([
  OrderStatus.PLACED,
  OrderStatus.PORTIONS_RESERVED,
  OrderStatus.PAYMENT_AUTHORIZED,
]);

export function canCancel(state: OrderState): boolean {
  return CANCELLABLE.has(state.status);
}

// Guard a saga RESULT before appending it: only apply a forward step from the expected status,
// and only compensate a resource that was acquired and not yet released. A duplicate or
// out-of-order result (Kafka is at-least-once) is a no-op — this is order-service's idempotency
// in place of an inbox table, backed by the optimistic-concurrency append.
export function canApply(state: OrderState, type: OrderEventType): boolean {
  switch (type) {
    case "PortionsReserved":
    case "PortionsSoldOut":
      return state.status === OrderStatus.PLACED;
    case "PaymentAuthorized":
    case "PaymentDeclined":
      return state.status === OrderStatus.PORTIONS_RESERVED;
    case "OrderAccepted":
    case "OrderRejectedByKitchen":
      return state.status === OrderStatus.PAYMENT_AUTHORIZED;
    case "CourierAssigned":
    case "NoCourierAvailable":
      return state.status === OrderStatus.ACCEPTED;
    case "DeliveryCompleted":
      return state.status === OrderStatus.COURIER_ASSIGNED;
    case "PaymentCaptured":
      return state.status === OrderStatus.DELIVERED;
    case "PortionsReleased":
      return state.reservationId !== null && !state.released;
    case "PaymentVoided":
      return state.paymentId !== null && !state.voided;
    case "CourierUnassigned":
      return state.assignmentId !== null && !state.unassigned;
    default:
      return false;
  }
}

export interface SagaAction {
  command: SagaCommand;
  payload:
    | ReservePortionsCommand
    | AuthorizePaymentCommand
    | AcceptOrderCommand
    | AssignCourierCommand
    | CapturePaymentCommand
    | ReleasePortionsCommand
    | VoidPaymentCommand
    | UnassignCourierCommand;
}

// The process manager's decision function: the next saga command(s) implied by the current
// state. Driven by the order's own event stream (no SagaInstance table) — re-deciding the same
// state yields the same commands, which the participants dedupe (the dispatcher uses a
// deterministic message id), so it is safe to re-run on every event and on restart.
export function decide(state: OrderState): SagaAction[] {
  const { orderId } = state;
  switch (state.status) {
    case OrderStatus.PLACED:
      return [
        {
          command: SagaCommand.ReservePortions,
          payload: {
            orderId,
            deliveryAddress: state.deliveryAddress,
            lines: state.lines.map((l) => ({ dropId: l.dropId, qty: l.qty })),
          },
        },
      ];
    case OrderStatus.PORTIONS_RESERVED:
      return [
        {
          command: SagaCommand.AuthorizePayment,
          payload: { orderId, customerId: state.customerId, amountCents: state.totalCents },
        },
      ];
    case OrderStatus.PAYMENT_AUTHORIZED:
      return [{ command: SagaCommand.AcceptOrder, payload: { orderId } }];
    case OrderStatus.ACCEPTED:
      return [
        { command: SagaCommand.AssignCourier, payload: { orderId, deliveryAddress: state.deliveryAddress } },
      ];
    case OrderStatus.DELIVERED:
      return [{ command: SagaCommand.CapturePayment, payload: { orderId } }];
    case OrderStatus.CANCELLED: {
      const actions: SagaAction[] = [];
      if (state.reservationId !== null && !state.released) {
        actions.push({ command: SagaCommand.ReleasePortions, payload: { orderId } });
      }
      if (state.paymentId !== null && !state.voided) {
        actions.push({ command: SagaCommand.VoidPayment, payload: { orderId } });
      }
      if (state.assignmentId !== null && !state.unassigned) {
        actions.push({ command: SagaCommand.UnassignCourier, payload: { orderId } });
      }
      return actions;
    }
    default:
      return []; // COURIER_ASSIGNED (await delivery), COMPLETED, REJECTED → nothing to do
  }
}

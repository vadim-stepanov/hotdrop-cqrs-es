import { CommandHandler, ICommandHandler } from "@nestjs/cqrs";
import { RpcException } from "@nestjs/microservices";
import { status as GrpcStatus } from "@grpc/grpc-js";
import { OrderStatus } from "@hotdrop/contracts";
import { OrderReadRepository, type OrderReadView } from "../../read-model/order-read.repository";
import { canCancel } from "../order.aggregate";
import { OrderRepository } from "../order.repository";
import type { OrderEvent } from "../order.events";

export class CancelOrderCommand {
  constructor(
    public readonly orderId: string,
    public readonly customerId: string,
  ) {}
}

// Customer cancellation (gateway → gRPC). Guards on the aggregate (loaded from the stream), then
// appends OrderCancellationRequested; the process manager reacts and emits the compensations
// (void payment / release portions) for whatever was acquired. Projected inline so the cancel
// response already reflects CANCELLED (read-your-writes); the actual compensations settle async.
@CommandHandler(CancelOrderCommand)
export class CancelOrderHandler implements ICommandHandler<CancelOrderCommand, OrderReadView> {
  constructor(
    private readonly repo: OrderRepository,
    private readonly read: OrderReadRepository,
  ) {}

  async execute({ orderId, customerId }: CancelOrderCommand): Promise<OrderReadView> {
    const { state, revision } = await this.repo.load(orderId);
    if (!state.exists || state.customerId !== customerId) {
      throw new RpcException({ code: GrpcStatus.NOT_FOUND, message: `order ${orderId} not found` });
    }
    if (state.status !== OrderStatus.CANCELLED && !canCancel(state)) {
      throw new RpcException({
        code: GrpcStatus.FAILED_PRECONDITION,
        message: `order ${orderId} cannot be cancelled in status ${state.status}`,
      });
    }
    if (state.status !== OrderStatus.CANCELLED) {
      const event: OrderEvent = {
        type: "OrderCancellationRequested",
        data: { reason: "CANCELLED_BY_CUSTOMER" },
      };
      const newRevision = await this.repo.append(orderId, [event], revision);
      await this.read.projectStatus(orderId, OrderStatus.CANCELLED, Number(newRevision));
    }
    const view = await this.read.get(orderId);
    if (!view) {
      throw new RpcException({ code: GrpcStatus.NOT_FOUND, message: `order ${orderId} not found` });
    }
    return view;
  }
}

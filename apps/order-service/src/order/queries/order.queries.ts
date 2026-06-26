import { IQueryHandler, QueryHandler } from "@nestjs/cqrs";
import { RpcException } from "@nestjs/microservices";
import { status as GrpcStatus } from "@grpc/grpc-js";
import { OrderReadRepository, type OrderReadView } from "../../read-model/order-read.repository";

// Read side: served entirely from the MongoDB read model (never the event store). Eventual
// consistency is acceptable — the creating event is projected inline, so a just-placed
// order is already readable; later status transitions catch up via the projector.

export class GetOrderQuery {
  constructor(
    public readonly orderId: string,
    public readonly customerId: string,
  ) {}
}

@QueryHandler(GetOrderQuery)
export class GetOrderHandler implements IQueryHandler<GetOrderQuery, OrderReadView> {
  constructor(private readonly read: OrderReadRepository) {}

  async execute({ orderId, customerId }: GetOrderQuery): Promise<OrderReadView> {
    const view = await this.read.get(orderId);
    if (!view || view.customerId !== customerId) {
      throw new RpcException({ code: GrpcStatus.NOT_FOUND, message: `order ${orderId} not found` });
    }
    return view;
  }
}

export class ListOrdersQuery {
  constructor(public readonly customerId: string) {}
}

@QueryHandler(ListOrdersQuery)
export class ListOrdersHandler implements IQueryHandler<ListOrdersQuery, OrderReadView[]> {
  constructor(private readonly read: OrderReadRepository) {}

  execute({ customerId }: ListOrdersQuery): Promise<OrderReadView[]> {
    return this.read.list(customerId);
  }
}

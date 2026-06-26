import { Controller } from "@nestjs/common";
import { CommandBus, QueryBus } from "@nestjs/cqrs";
import { GrpcMethod } from "@nestjs/microservices";
import type { OrderReadView } from "../read-model/order-read.repository";
import { CancelOrderCommand } from "./commands/cancel-order.command";
import { PlaceOrderCommand } from "./commands/place-order.command";
import { GetOrderQuery, ListOrdersQuery } from "./queries/order.queries";
import type { PlaceOrderInput } from "./place-order.input";

// gRPC server for the gateway's order command/query calls (proto service OrderQuery). The thin
// controller just translates to CQRS bus messages — the command/query split is the showcase.
@Controller()
export class OrderGrpcController {
  constructor(
    private readonly commands: CommandBus,
    private readonly queries: QueryBus,
  ) {}

  @GrpcMethod("OrderQuery", "PlaceOrder")
  placeOrder(request: PlaceOrderInput): Promise<{ orderId: string; status: string }> {
    return this.commands.execute(new PlaceOrderCommand(request));
  }

  @GrpcMethod("OrderQuery", "GetOrder")
  getOrder(request: { orderId: string; customerId: string }): Promise<OrderReadView> {
    return this.queries.execute(new GetOrderQuery(request.orderId, request.customerId));
  }

  @GrpcMethod("OrderQuery", "ListOrders")
  async listOrders(request: { customerId: string }): Promise<{ orders: OrderReadView[] }> {
    return { orders: await this.queries.execute(new ListOrdersQuery(request.customerId)) };
  }

  @GrpcMethod("OrderQuery", "CancelOrder")
  cancelOrder(request: { orderId: string; customerId: string }): Promise<OrderReadView> {
    return this.commands.execute(new CancelOrderCommand(request.orderId, request.customerId));
  }
}

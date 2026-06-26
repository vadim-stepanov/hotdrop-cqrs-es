import { CommandHandler, ICommandHandler } from "@nestjs/cqrs";
import { OrderStatus } from "@hotdrop/contracts";
import { OrderReadRepository } from "../../read-model/order-read.repository";
import { OrderRepository } from "../order.repository";
import type { OrderEvent } from "../order.events";
import type { PlaceOrderInput } from "../place-order.input";

export class PlaceOrderCommand {
  constructor(public readonly input: PlaceOrderInput) {}
}

// Write side: append OrderPlaced to a fresh stream (NO_STREAM guard ensures one creation), then
// project the creating event inline so the synchronous REST contract's read-your-writes holds —
// an immediate GET finds the order at status PLACED. The saga then advances
// asynchronously as the process manager reacts to the new stream.
@CommandHandler(PlaceOrderCommand)
export class PlaceOrderHandler
  implements ICommandHandler<PlaceOrderCommand, { orderId: string; status: string }>
{
  constructor(
    private readonly repo: OrderRepository,
    private readonly read: OrderReadRepository,
  ) {}

  async execute({ input }: PlaceOrderCommand): Promise<{ orderId: string; status: string }> {
    const orderId = crypto.randomUUID();
    const lines = input.lines.map((l) => ({
      dropId: l.dropId,
      qty: l.qty,
      unitPriceCents: l.unitPriceCents,
    }));
    const totalCents = lines.reduce((sum, l) => sum + l.qty * l.unitPriceCents, 0);

    const placed: OrderEvent = {
      type: "OrderPlaced",
      data: { customerId: input.customerId, deliveryAddress: input.deliveryAddress, totalCents, lines },
    };
    await this.repo.append(orderId, [placed], null);
    await this.read.projectPlaced(orderId, {
      customerId: input.customerId,
      deliveryAddress: input.deliveryAddress,
      totalCents,
      lines,
      status: OrderStatus.PLACED,
    });

    return { orderId, status: OrderStatus.PLACED };
  }
}

import asyncio
import sys

from temporalio.client import Client, WorkflowFailureError
from temporalio.common import WorkflowIDReusePolicy

from orderflow.models import TASK_QUEUE, Order
from orderflow.workflows import OrderWorkflow


async def main(order_id, card, qty, day):
    client = await Client.connect("localhost:7233")
    order = Order(
        order_id=order_id,
        email="sam@example.com",
        sku="LAMP-01",
        qty=qty,
        amount_cents=4999 * qty,
        card=card,
        address="12 Elm Street",
        day_seconds=day,
    )
    handle = await client.start_workflow(
        OrderWorkflow.run,
        order,
        id=f"order-{order_id}",
        task_queue=TASK_QUEUE,
        id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
    )
    print("started", handle.id, flush=True)
    try:
        print(await handle.result())
    except WorkflowFailureError as err:
        print("failed:", err.cause)
        root = err.cause
        while root.cause:
            root = root.cause
        if root is not err.cause:
            print("  root cause:", root)


if __name__ == "__main__":
    card = sys.argv[2] if len(sys.argv) > 2 else "tok_visa"
    qty = int(sys.argv[3]) if len(sys.argv) > 3 else 1
    day = int(sys.argv[4]) if len(sys.argv) > 4 else 86_400
    asyncio.run(main(sys.argv[1], card, qty, day))

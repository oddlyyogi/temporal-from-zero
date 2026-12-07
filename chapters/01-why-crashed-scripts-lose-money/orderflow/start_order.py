import asyncio
import sys

from temporalio.client import Client

from orderflow.models import TASK_QUEUE, Order
from orderflow.workflows import OrderWorkflow


async def main(order_id):
    client = await Client.connect("localhost:7233")
    order = Order(
        order_id=order_id,
        email="sam@example.com",
        sku="LAMP-01",
        qty=1,
        amount_cents=4999,
        card="tok_visa",
        address="12 Elm Street",
    )
    handle = await client.start_workflow(
        OrderWorkflow.run,
        order,
        id=f"order-{order_id}",
        task_queue=TASK_QUEUE,
    )
    print("started", handle.id, flush=True)
    print(await handle.result())


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))

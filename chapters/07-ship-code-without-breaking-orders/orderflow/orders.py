"""Talk to an order: python -m orderflow.orders ID COMMAND [VALUE]"""
import asyncio
import sys

from temporalio.client import Client, WorkflowUpdateFailedError

from orderflow.workflows import OrderWorkflow


async def main(order_id, command, value=None):
    client = await Client.connect("localhost:7233")
    handle = client.get_workflow_handle_for(
        OrderWorkflow.run, f"order-{order_id}"
    )
    if command == "status":
        print(await handle.query(OrderWorkflow.status))
    elif command in ("approve", "reject"):
        signal = getattr(OrderWorkflow, command)
        await handle.signal(signal, value)
        print(command, "sent")
    elif command == "address":
        try:
            update = OrderWorkflow.change_address
            print(await handle.execute_update(update, value))
        except WorkflowUpdateFailedError as err:
            print("rejected:", err.cause)
    elif command == "cancel":
        await handle.cancel()
        print("cancel requested")


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))

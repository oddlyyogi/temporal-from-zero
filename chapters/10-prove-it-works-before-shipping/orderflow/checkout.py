"""Checkout: start an order and get an answer in one call."""

import asyncio
import sys

from temporalio.client import Client, WithStartWorkflowOperation
from temporalio.common import WorkflowIDConflictPolicy

from orderflow.models import TASK_QUEUE, Order
from orderflow.workflows import OrderWorkflow


async def main(order_id, qty):
    client = await Client.connect("localhost:7233")
    order = Order(
        order_id,
        "sam@example.com",
        "LAMP-01",
        qty,
        4999 * qty,
        "tok_visa",
        "12 Elm Street",
    )
    start = WithStartWorkflowOperation(
        OrderWorkflow.run,
        order,
        id=f"order-{order_id}",
        task_queue=TASK_QUEUE,
        id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
    )
    answer = await client.execute_update_with_start_workflow(
        OrderWorkflow.accept, start_workflow_operation=start
    )
    print(answer)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], int(sys.argv[2])))

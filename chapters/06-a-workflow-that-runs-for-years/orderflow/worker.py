import asyncio
from concurrent.futures import ThreadPoolExecutor

from temporalio.client import Client
from temporalio.worker import Worker

from orderflow import activities
from orderflow.loyalty import LoyaltyWorkflow
from orderflow.models import TASK_QUEUE
from orderflow.parcels import ParcelWorkflow
from orderflow.restock import RestockWorkflow
from orderflow.workflows import OrderWorkflow


async def main():
    client = await Client.connect("localhost:7233")
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[
            OrderWorkflow,
            RestockWorkflow,
            ParcelWorkflow,
            LoyaltyWorkflow,
        ],
        activities=[
            activities.reserve_stock,
            activities.charge_card,
            activities.release_stock,
            activities.refund_payment,
            activities.ship_order,
            activities.send_email,
            activities.import_stock,
            activities.verify_address,
            activities.ship_parcel,
            activities.email_parcel,
            activities.award_points,
            activities.tier_email,
        ],
        activity_executor=ThreadPoolExecutor(max_workers=10),
    )
    print("worker started, waiting for tasks", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())

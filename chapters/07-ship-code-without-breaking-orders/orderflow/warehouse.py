"""The warehouse worker: packing stations, on their own task queue."""
import asyncio
from concurrent.futures import ThreadPoolExecutor

from temporalio.client import Client
from temporalio.worker import Worker

from orderflow import activities
from orderflow.models import WAREHOUSE_QUEUE

STATIONS = 2


async def main():
    client = await Client.connect("localhost:7233")
    worker = Worker(
        client,
        task_queue=WAREHOUSE_QUEUE,
        activities=[activities.pack_parcel],
        max_concurrent_activities=STATIONS,
        activity_executor=ThreadPoolExecutor(STATIONS),
    )
    print(f"warehouse worker started: {STATIONS} stations", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())

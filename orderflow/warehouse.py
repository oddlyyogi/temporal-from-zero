"""The warehouse worker: packing stations, on their own task queue."""

import asyncio
from concurrent.futures import ThreadPoolExecutor

from temporalio.client import Client
from temporalio.envconfig import ClientConfig
from temporalio.worker import Worker

from orderflow import activities
from orderflow.models import WAREHOUSE_QUEUE

STATIONS = 2


async def main():
    config = ClientConfig.load_client_connect_config()
    config.setdefault("target_host", "localhost:7233")
    client = await Client.connect(**config)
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

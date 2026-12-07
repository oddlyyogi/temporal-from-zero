import asyncio
from concurrent.futures import ThreadPoolExecutor

from temporalio.client import Client
from temporalio.envconfig import ClientConfig
from temporalio.worker import Worker

from paymentsvc.service import (
    PaymentsHandler,
    PaymentWorkflow,
    take_payment,
)


async def main():
    config = ClientConfig.load_client_connect_config()
    config.setdefault("target_host", "localhost:7233")
    config.setdefault("namespace", "payments")
    client = await Client.connect(**config)
    worker = Worker(
        client,
        task_queue="payments",
        workflows=[PaymentWorkflow],
        activities=[take_payment],
        nexus_service_handlers=[PaymentsHandler()],
        activity_executor=ThreadPoolExecutor(5),
    )
    print("payments worker started", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())

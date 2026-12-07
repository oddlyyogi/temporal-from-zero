import asyncio
import signal
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

from temporalio.client import Client
from temporalio.common import WorkerDeploymentVersion
from temporalio.contrib.opentelemetry import TracingInterceptor
from temporalio.envconfig import ClientConfig
from temporalio.worker import Worker, WorkerDeploymentConfig

from orderflow import activities
from orderflow.loyalty import LoyaltyWorkflow
from orderflow.models import TASK_QUEUE
from orderflow.parcels import ParcelWorkflow
from orderflow.report import SalesReportWorkflow
from orderflow.restock import RestockWorkflow
from orderflow.telemetry import runtime, setup_logging, setup_tracing
from orderflow.workflows import OrderWorkflow


async def main():
    setup_logging()
    setup_tracing()
    config = ClientConfig.load_client_connect_config()
    config.setdefault("target_host", "localhost:7233")
    client = await Client.connect(
        **config,
        runtime=runtime(9464),
        interceptors=[TracingInterceptor()],
    )
    build_id = sys.argv[1] if len(sys.argv) > 1 else None
    versioning = None
    if build_id:
        versioning = WorkerDeploymentConfig(
            version=WorkerDeploymentVersion("orderflow", build_id),
            use_worker_versioning=True,
        )
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[
            OrderWorkflow,
            RestockWorkflow,
            ParcelWorkflow,
            LoyaltyWorkflow,
            SalesReportWorkflow,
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
            activities.sales_report,
        ],
        max_concurrent_activities=20,
        activity_executor=ThreadPoolExecutor(max_workers=20),
        deployment_config=versioning,
        graceful_shutdown_timeout=timedelta(seconds=30),
    )
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    print(f"worker started, build {build_id or 'unversioned'}", flush=True)
    async with worker:
        await stop.wait()


if __name__ == "__main__":
    asyncio.run(main())

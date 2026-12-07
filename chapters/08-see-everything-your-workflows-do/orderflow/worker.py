import asyncio
import sys
from concurrent.futures import ThreadPoolExecutor

from temporalio.client import Client
from temporalio.common import WorkerDeploymentVersion
from temporalio.contrib.opentelemetry import TracingInterceptor
from temporalio.worker import Worker, WorkerDeploymentConfig

from orderflow import activities
from orderflow.loyalty import LoyaltyWorkflow
from orderflow.models import TASK_QUEUE
from orderflow.parcels import ParcelWorkflow
from orderflow.report import SalesReportWorkflow
from orderflow.telemetry import runtime, setup_logging, setup_tracing
from orderflow.restock import RestockWorkflow
from orderflow.workflows import OrderWorkflow


async def main():
    setup_logging()
    setup_tracing()
    client = await Client.connect(
        "localhost:7233",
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
        activity_executor=ThreadPoolExecutor(max_workers=10),
        deployment_config=versioning,
    )
    print(f"worker started, build {build_id or 'unversioned'}", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())

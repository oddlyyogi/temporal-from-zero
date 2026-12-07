import asyncio
import shutil
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from temporalio.api.workflowservice.v1 import (
    SetWorkerDeploymentCurrentVersionRequest as SetCurrent,
)
from temporalio.common import WorkerDeploymentVersion
from temporalio.service import RPCError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker, WorkerDeploymentConfig

from orderflow import activities as a
from orderflow.loyalty import POINTS, TIER, LoyaltyWorkflow
from orderflow.models import WAREHOUSE_QUEUE, Order
from orderflow.parcels import ParcelWorkflow
from orderflow.workflows import OrderWorkflow
from paymentsvc.service import (
    PaymentsHandler,
    PaymentWorkflow,
    take_payment,
)

BUILD = WorkerDeploymentVersion("orderflow", "test")

ORDER_ACTIVITIES = [
    a.reserve_stock,
    a.release_stock,
    a.refund_payment,
    a.send_email,
    a.ship_parcel,
    a.email_parcel,
    a.award_points,
    a.tier_email,
]


async def make_current(client):
    req = SetCurrent(
        namespace=client.namespace,
        deployment_name=BUILD.deployment_name,
        build_id=BUILD.build_id,
    )
    svc = client.workflow_service
    for _ in range(100):
        try:
            await svc.set_worker_deployment_current_version(req)
            return
        except RPCError:
            await asyncio.sleep(0.2)
    raise TimeoutError("the test build never registered")


@pytest.mark.integration
async def test_order_end_to_end(ledger):
    cli = shutil.which("temporal")
    async with await WorkflowEnvironment.start_local(
        dev_server_existing_path=cli,
        search_attributes=[POINTS, TIER],
    ) as env:
        await env.create_nexus_endpoint("payments-endpoint", "payments")
        pool = ThreadPoolExecutor(10)
        orders = Worker(
            env.client,
            task_queue="orders",
            workflows=[OrderWorkflow, ParcelWorkflow, LoyaltyWorkflow],
            activities=ORDER_ACTIVITIES,
            activity_executor=pool,
            deployment_config=WorkerDeploymentConfig(
                version=BUILD, use_worker_versioning=True
            ),
        )
        warehouse = Worker(
            env.client,
            task_queue=WAREHOUSE_QUEUE,
            activities=[a.pack_parcel],
            activity_executor=pool,
        )
        payments = Worker(
            env.client,
            task_queue="payments",
            workflows=[PaymentWorkflow],
            activities=[take_payment],
            nexus_service_handlers=[PaymentsHandler()],
            activity_executor=pool,
        )
        order = Order(
            "E-1",
            "t@example.com",
            "LAMP-01",
            2,
            9998,
            "tok_visa",
            "1 Rd",
            day_seconds=1,
        )
        async with orders, warehouse, payments:
            await make_current(env.client)
            result = await env.client.execute_workflow(
                OrderWorkflow.run,
                order,
                id=f"e2e-{uuid.uuid4()}",
                task_queue="orders",
            )
    assert "paid pay_" in result
    kinds = [e["kind"] for e in ledger()]
    assert kinds.count("charge") == 1
    assert "pack" in kinds and "ship" in kinds

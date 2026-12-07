import uuid

from temporalio import activity
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from orderflow.models import WAREHOUSE_QUEUE, Parcel
from orderflow.parcels import ParcelWorkflow


@activity.defn(name="pack_parcel")
async def pack(parcel: Parcel) -> None:
    pass


@activity.defn(name="ship_parcel")
async def ship(parcel: Parcel) -> str:
    return "trk_test"


@activity.defn(name="email_parcel")
async def email(parcel: Parcel, subject: str) -> None:
    pass


PARCEL = Parcel("T-1", 1, 2, "1 Rd", "t@example.com", 86_400)


async def run_parcel(env, deliver):
    orders = Worker(
        env.client,
        task_queue="orders",
        workflows=[ParcelWorkflow],
        activities=[ship, email],
    )
    warehouse = Worker(env.client, task_queue=WAREHOUSE_QUEUE, activities=[pack])
    async with orders, warehouse:
        handle = await env.client.start_workflow(
            ParcelWorkflow.run,
            PARCEL,
            id=f"p-{uuid.uuid4()}",
            task_queue="orders",
        )
        if deliver:
            await handle.signal("delivered")
        return await handle.result()


async def test_parcel_delivered():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        result = await run_parcel(env, deliver=True)
    assert result == "parcel 1: trk_test delivered"


async def test_parcel_missing_after_five_days():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        result = await run_parcel(env, deliver=False)
    assert result == "parcel 1: trk_test missing"

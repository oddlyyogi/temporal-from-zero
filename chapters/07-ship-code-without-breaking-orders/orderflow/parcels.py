import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy, VersioningBehavior

with workflow.unsafe.imports_passed_through():
    from orderflow import activities
    from orderflow.models import WAREHOUSE_QUEUE, Parcel

STEP = timedelta(seconds=10)
DELIVERY_DAYS = 5


@workflow.defn(versioning_behavior=VersioningBehavior.PINNED)
class ParcelWorkflow:
    def __init__(self) -> None:
        self.delivered = False

    @workflow.run
    async def run(self, parcel: Parcel) -> str:
        await workflow.execute_activity(
            activities.pack_parcel,
            parcel,
            task_queue=WAREHOUSE_QUEUE,
            start_to_close_timeout=STEP,
        )
        tracking = await workflow.execute_activity(
            activities.ship_parcel,
            parcel,
            start_to_close_timeout=STEP,
            retry_policy=RetryPolicy(maximum_attempts=3),
        )
        n, oid = parcel.number, parcel.order_id
        subject = f"Parcel {n} of order {oid} shipped"
        await workflow.execute_activity(
            activities.email_parcel,
            args=[parcel, subject],
            start_to_close_timeout=STEP,
        )
        days = timedelta(seconds=DELIVERY_DAYS * parcel.day_seconds)
        deadline = asyncio.create_task(
            workflow.sleep(days, summary="delivery")
        )
        arrived = asyncio.create_task(
            workflow.wait_condition(lambda: self.delivered)
        )
        done, _ = await workflow.wait(
            [deadline, arrived], return_when=asyncio.FIRST_COMPLETED
        )
        (deadline if arrived in done else arrived).cancel()
        state = "delivered" if arrived in done else "missing"
        return f"parcel {parcel.number}: {tracking} {state}"

    @workflow.signal(name="delivered")
    def delivered_signal(self) -> None:
        self.delivered = True

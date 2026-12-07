import uuid
from datetime import timedelta

from temporalio import activity
from temporalio.api.enums.v1 import IndexedValueType
from temporalio.api.operatorservice.v1 import AddSearchAttributesRequest
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from orderflow.loyalty import POINTS, TIER, LoyaltyWorkflow, tier_for
from orderflow.models import LoyaltyAccount, Purchase


def test_tier_boundaries():
    assert tier_for(0) == "bronze"
    assert tier_for(999) == "bronze"
    assert tier_for(1_000) == "silver"
    assert tier_for(5_000) == "gold"


@activity.defn(name="tier_email")
async def tier_email(customer: str, tier: str) -> None:
    pass


async def register_search_attributes(client):
    kinds = IndexedValueType
    req = AddSearchAttributesRequest(
        namespace=client.namespace,
        search_attributes={
            POINTS.name: kinds.INDEXED_VALUE_TYPE_INT,
            TIER.name: kinds.INDEXED_VALUE_TYPE_KEYWORD,
        },
    )
    await client.operator_service.add_search_attributes(req)


async def test_points_expire_after_a_year_without_purchases():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        await register_search_attributes(env.client)
        worker = Worker(
            env.client,
            task_queue="orders",
            workflows=[LoyaltyWorkflow],
            activities=[tier_email],
        )
        async with worker:
            handle = await env.client.start_workflow(
                LoyaltyWorkflow.run,
                LoyaltyAccount("t@example.com"),
                id=f"loyalty-{uuid.uuid4()}",
                task_queue="orders",
            )
            purchase = Purchase("L-1", 200_000)
            await handle.signal(LoyaltyWorkflow.purchase, purchase)
            account = await handle.query(LoyaltyWorkflow.balance)
            assert account.points == 2_000
            await env.sleep(timedelta(days=366))
            account = await handle.query(LoyaltyWorkflow.balance)
            assert (account.points, account.tier) == (0, "bronze")

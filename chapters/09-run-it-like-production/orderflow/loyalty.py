"""A customer's loyalty account: one workflow per customer, for years."""
import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import SearchAttributeKey, VersioningBehavior

with workflow.unsafe.imports_passed_through():
    from orderflow import activities
    from orderflow.models import LoyaltyAccount, Purchase

POINTS = SearchAttributeKey.for_int("LoyaltyPoints")
TIER = SearchAttributeKey.for_keyword("LoyaltyTier")
TIERS = [(5_000, "gold"), (1_000, "silver"), (0, "bronze")]
EXPIRY_DAYS = 365
REMEMBER = 100
STEP = timedelta(seconds=10)


def tier_for(points: int) -> str:
    return next(name for limit, name in TIERS if points >= limit)


@workflow.defn(versioning_behavior=VersioningBehavior.AUTO_UPGRADE)
class LoyaltyWorkflow:
    @workflow.init
    def __init__(self, account: LoyaltyAccount) -> None:
        self.account = account
        self.queue: list[Purchase] = []

    def time_to_continue(self) -> bool:
        return workflow.info().is_continue_as_new_suggested()

    @workflow.signal
    def purchase(self, purchase: Purchase) -> None:
        self.queue.append(purchase)

    @workflow.query
    def balance(self) -> LoyaltyAccount:
        return self.account

    @workflow.update
    async def redeem(self, points: int) -> int:
        self.account.points -= points
        await self.retier()
        return self.account.points

    @redeem.validator
    def check_redeem(self, points: int) -> None:
        if points <= 0 or points > self.account.points:
            have = self.account.points
            raise ValueError(f"cannot redeem {points}, balance is {have}")

    def publish(self):
        workflow.upsert_search_attributes(
            [
                POINTS.value_set(self.account.points),
                TIER.value_set(self.account.tier),
            ]
        )

    async def expire(self):
        self.account.points = 0
        await self.retier()

    async def add(self, purchase):
        if purchase.order_id in self.account.recent:
            return
        recent = self.account.recent + [purchase.order_id]
        self.account.recent = recent[-REMEMBER:]
        self.account.points += purchase.cents // 100
        if workflow.patched("gold-bonus") and self.account.tier == "gold":
            self.account.points += purchase.cents // 1000
        await self.retier()

    async def retier(self):
        tier = tier_for(self.account.points)
        if tier != self.account.tier:
            self.account.tier = tier
            await workflow.execute_activity(
                activities.tier_email,
                args=[self.account.customer, tier],
                start_to_close_timeout=STEP,
            )
        self.publish()

    @workflow.run
    async def run(self, account: LoyaltyAccount) -> None:
        idle = timedelta(seconds=EXPIRY_DAYS * account.day_seconds)
        while True:
            try:
                await workflow.wait_condition(
                    lambda: bool(self.queue) or self.time_to_continue(),
                    timeout=idle,
                    timeout_summary="points expiry",
                )
            except asyncio.TimeoutError:
                await self.expire()
            while self.queue:
                await self.add(self.queue.pop(0))
            if self.time_to_continue():
                finished = workflow.all_handlers_finished
                await workflow.wait_condition(finished)
                workflow.continue_as_new(self.account)

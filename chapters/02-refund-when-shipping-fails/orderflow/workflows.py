import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    CancelledError,
)

with workflow.unsafe.imports_passed_through():
    from orderflow import activities
    from orderflow.models import Order

STEP = timedelta(seconds=10)
PAYMENT_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=30),
    maximum_attempts=5,
    non_retryable_error_types=["CardDeclined"],
)
SHIP_RETRY = RetryPolicy(maximum_attempts=3)


@workflow.defn
class OrderWorkflow:
    @workflow.run
    async def run(self, order: Order) -> str:
        placed_at = workflow.now()
        undo = []
        try:
            await self.step(activities.reserve_stock, order)
            undo.append((activities.release_stock, [order]))
            payment = await self.step(
                activities.charge_card, order, retry=PAYMENT_RETRY
            )
            undo.append((activities.refund_payment, [order, payment]))
            tracking = await self.step(
                activities.ship_order, order, retry=SHIP_RETRY
            )
        except ActivityError as err:
            reason = str(err.cause)
            await self.compensate(order, undo, reason)
            if isinstance(err.cause, CancelledError):
                raise
            raise ApplicationError(
                f"order {order.order_id}: {reason}"
            ) from err
        except asyncio.CancelledError:
            await self.compensate(order, undo, "cancelled")
            raise
        await self.step(
            activities.send_email, order, "Your order has shipped"
        )
        summary = f"order {order.order_id} placed {placed_at:%H:%M:%S}"
        return f"{summary}: paid {payment}, shipped {tracking}"

    async def step(self, fn, *args, retry=None):
        return await workflow.execute_activity(
            fn,
            args=args,
            start_to_close_timeout=STEP,
            retry_policy=retry,
        )

    async def compensate(self, order, undo, reason):
        for fn, args in reversed(undo):
            await self.step(fn, *args)
        await self.step(
            activities.send_email, order, f"Order cancelled: {reason}"
        )

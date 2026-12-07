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
    from orderflow.models import Order, OrderStatus

STEP = timedelta(seconds=10)
PAYMENT_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=30),
    maximum_attempts=5,
    non_retryable_error_types=["CardDeclined"],
)
SHIP_RETRY = RetryPolicy(maximum_attempts=3)
APPROVAL_CENTS = 50_000


@workflow.defn
class OrderWorkflow:
    @workflow.init
    def __init__(self, order: Order) -> None:
        self.order = order
        self.stage = "received"
        self.approved_by = None
        self.rejection = None

    @workflow.run
    async def run(self, order: Order) -> str:
        placed_at = workflow.now()
        undo = []
        try:
            await self.step(activities.reserve_stock, order)
            undo.append((activities.release_stock, [order]))
            if order.amount_cents >= APPROVAL_CENTS:
                self.stage = "awaiting approval"
                await workflow.wait_condition(
                    lambda: bool(self.approved_by or self.rejection)
                )
                if self.rejection:
                    await self.compensate(order, undo, self.rejection)
                    raise ApplicationError(
                        f"order {order.order_id}: {self.rejection}"
                    )
            self.stage = "paying"
            payment = await self.step(
                activities.charge_card, order, retry=PAYMENT_RETRY
            )
            undo.append((activities.refund_payment, [order, payment]))
            self.stage = "shipping"
            tracking = await self.step(
                activities.ship_order, self.order, retry=SHIP_RETRY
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
        self.stage = "shipped"
        await self.step(
            activities.send_email, order, "Your order has shipped"
        )
        await workflow.wait_condition(workflow.all_handlers_finished)
        summary = f"order {order.order_id} placed {placed_at:%H:%M:%S}"
        return f"{summary}: paid {payment}, shipped {tracking}"

    @workflow.signal
    def approve(self, manager: str) -> None:
        self.approved_by = manager

    @workflow.signal
    def reject(self, reason: str) -> None:
        self.rejection = reason

    @workflow.query
    def status(self) -> OrderStatus:
        return OrderStatus(
            self.order.order_id,
            self.stage,
            self.order.address,
            self.approved_by,
        )

    @workflow.update
    async def change_address(self, address: str) -> str:
        await self.step(activities.verify_address, address)
        if self.stage in ("shipping", "shipped", "cancelled"):
            raise ApplicationError(f"too late: the order is {self.stage}")
        old = self.order.address
        self.order.address = address
        return f"address changed from {old} to {address}"

    @change_address.validator
    def check_address(self, address: str) -> None:
        if not address.strip():
            raise ValueError("address must not be empty")
        if self.stage in ("shipping", "shipped", "cancelled"):
            raise ValueError(f"too late: the order is {self.stage}")

    @workflow.update
    def accept(self) -> str:
        if self.order.amount_cents >= APPROVAL_CENTS:
            return f"order {self.order.order_id} waits for approval"
        return f"order {self.order.order_id} accepted"

    async def step(self, fn, *args, retry=None):
        return await workflow.execute_activity(
            fn,
            args=args,
            start_to_close_timeout=STEP,
            retry_policy=retry,
        )

    async def compensate(self, order, undo, reason):
        self.stage = "cancelled"
        for fn, args in reversed(undo):
            await self.step(fn, *args)
        await self.step(
            activities.send_email, order, f"Order cancelled: {reason}"
        )

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import Priority, RetryPolicy, VersioningBehavior
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    CancelledError,
    ChildWorkflowError,
    NexusOperationError,
)

with workflow.unsafe.imports_passed_through():
    from orderflow import activities
    from orderflow.models import Order, OrderStatus, split_into_parcels
    from orderflow.parcels import ParcelWorkflow
    from orderflow.payments_api import ChargeRequest, PaymentsService

STEP = timedelta(seconds=10)
PAYMENT_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=30),
    maximum_attempts=5,
    non_retryable_error_types=["CardDeclined"],
)
SHIP_RETRY = RetryPolicy(maximum_attempts=3)
STEP_ERRORS = (ActivityError, ChildWorkflowError, NexusOperationError)
APPROVAL_CENTS = 50_000
PAY_DAYS = 3


@workflow.defn(versioning_behavior=VersioningBehavior.PINNED)
class OrderWorkflow:
    @workflow.init
    def __init__(self, order: Order) -> None:
        self.order = order
        self.stage = "received"
        self.approved_by = None
        self.rejection = None
        self.paid_ref = None

    @workflow.run
    async def run(self, order: Order) -> str:
        placed_at = workflow.now()
        workflow.logger.info("order %s placed", order.order_id)
        undo = []
        try:
            await self.step(activities.reserve_stock, order)
            undo.append((activities.release_stock, [order]))
            if order.amount_cents >= APPROVAL_CENTS:
                self.stage = "awaiting approval"
                try:
                    await workflow.wait_condition(
                        lambda: bool(self.approved_by or self.rejection),
                        timeout=self.days(2),
                        timeout_summary="approval deadline",
                    )
                except asyncio.TimeoutError:
                    self.rejection = "no approval within two days"
                if self.rejection:
                    await self.compensate(order, undo, self.rejection)
                    raise ApplicationError(
                        f"order {order.order_id}: {self.rejection}"
                    )
            self.stage = "paying"
            if order.card == "invoice":
                payment = await self.wait_for_payment(order)
                if payment is None:
                    await self.compensate(order, undo, "not paid in time")
                    raise ApplicationError(
                        f"order {order.order_id}: not paid in time"
                    )
            else:
                payment = await self.pay(order)
            undo.append((activities.refund_payment, [order, payment]))
            workflow.logger.info("order %s paid", order.order_id)
            workflow.deprecate_patch("payment-receipt")
            await self.step(activities.send_email, order, "Payment receipt")
            self.stage = "shipping"
            parcels = split_into_parcels(self.order)
            results = await asyncio.gather(*[self.ship(p) for p in parcels])
        except STEP_ERRORS as err:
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
        self.stage = "complete"
        await self.step(
            activities.send_email, order, "Your order is complete"
        )
        await self.step(activities.award_points, order)
        await self.step(activities.send_email, order, "Thanks for shopping")
        await workflow.wait_condition(workflow.all_handlers_finished)
        summary = f"order {order.order_id} placed {placed_at:%H:%M:%S}"
        result = f"paid {payment}; " + "; ".join(results)
        return f"{summary}: {result}"

    @workflow.signal
    def approve(self, manager: str) -> None:
        self.approved_by = manager

    @workflow.signal
    def reject(self, reason: str) -> None:
        self.rejection = reason

    @workflow.signal
    def paid(self, reference: str) -> None:
        self.paid_ref = reference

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

    def days(self, n):
        return timedelta(seconds=n * self.order.day_seconds)

    def ship(self, parcel):
        return workflow.execute_child_workflow(
            ParcelWorkflow.run,
            parcel,
            id=f"order-{parcel.order_id}-parcel-{parcel.number}",
            priority=Priority(priority_key=1 if self.order.express else 3),
        )

    async def step(self, fn, *args, retry=None):
        return await workflow.execute_activity(
            fn,
            args=args,
            start_to_close_timeout=STEP,
            retry_policy=retry,
        )

    async def wait_for_payment(self, order):
        self.stage = "awaiting payment"
        for day in range(1, PAY_DAYS + 1):
            try:
                await workflow.wait_condition(
                    lambda: self.paid_ref is not None, timeout=self.days(1)
                )
                return self.paid_ref
            except asyncio.TimeoutError:
                if day < PAY_DAYS:
                    subject = f"Reminder: please pay order {order.order_id}"
                    await self.step(activities.send_email, order, subject)
        return None

    async def pay(self, order):
        payments = workflow.create_nexus_client(
            service=PaymentsService, endpoint="payments-endpoint"
        )
        check = PaymentsService.check_card
        await payments.execute_operation(check, order.card)
        req = ChargeRequest(order.order_id, order.amount_cents, order.card)
        return await payments.execute_operation(PaymentsService.charge, req)

    async def compensate(self, order, undo, reason):
        self.stage = "cancelled"
        for fn, args in reversed(undo):
            await self.step(fn, *args)
        await self.step(
            activities.send_email, order, f"Order cancelled: {reason}"
        )

from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from orderflow import activities
    from orderflow.models import Order

STEP = timedelta(seconds=10)


@workflow.defn
class OrderWorkflow:
    @workflow.run
    async def run(self, order: Order) -> str:
        placed_at = workflow.now()
        await workflow.execute_activity(
            activities.reserve_stock,
            order,
            start_to_close_timeout=STEP,
        )
        payment = await workflow.execute_activity(
            activities.charge_card, order, start_to_close_timeout=STEP
        )
        tracking = await workflow.execute_activity(
            activities.ship_order, order, start_to_close_timeout=STEP
        )
        await workflow.execute_activity(
            activities.send_email, order, start_to_close_timeout=STEP
        )
        summary = f"order {order.order_id} placed {placed_at:%H:%M:%S}"
        return f"{summary}: paid {payment}, shipped {tracking}"

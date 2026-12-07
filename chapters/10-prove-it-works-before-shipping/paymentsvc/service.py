from datetime import timedelta

import nexusrpc
from nexusrpc.handler import (
    StartOperationContext,
    service_handler,
    sync_operation,
)
from temporalio import activity, nexus, workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from orderflow.payments_api import ChargeRequest, PaymentsService
    from shop import services


@activity.defn
def take_payment(req: ChargeRequest) -> str:
    info = activity.info()
    key = f"{info.workflow_run_id}-{info.activity_id}"
    return services.charge(req.order_id, req.cents, req.card, key=key)


@workflow.defn
class PaymentWorkflow:
    @workflow.run
    async def run(self, req: ChargeRequest) -> str:
        policy = RetryPolicy(
            maximum_attempts=5, non_retryable_error_types=["CardDeclined"]
        )
        return await workflow.execute_activity(
            take_payment,
            req,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=policy,
        )


@service_handler(service=PaymentsService)
class PaymentsHandler:
    @sync_operation
    async def check_card(self, ctx: StartOperationContext, card: str) -> str:
        if card == "tok_declined":
            state = nexusrpc.OperationErrorState.FAILED
            raise nexusrpc.OperationError("card is blocked", state=state)
        return "ok"

    @nexus.workflow_run_operation
    async def charge(
        self, ctx: nexus.WorkflowRunOperationContext, req: ChargeRequest
    ) -> nexus.WorkflowHandle[str]:
        return await ctx.start_workflow(
            PaymentWorkflow.run, req, id=f"payment-{req.order_id}"
        )

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy, VersioningBehavior

with workflow.unsafe.imports_passed_through():
    from orderflow import activities


@workflow.defn(versioning_behavior=VersioningBehavior.PINNED)
class SalesReportWorkflow:
    @workflow.run
    async def run(self) -> str:
        stamp = workflow.now().strftime("%Y-%m-%d %H:%M:%S")
        return await workflow.execute_activity(
            activities.sales_report,
            stamp,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(maximum_attempts=2),
        )

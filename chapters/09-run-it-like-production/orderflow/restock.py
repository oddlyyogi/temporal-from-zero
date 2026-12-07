from datetime import timedelta

from temporalio import workflow
from temporalio.common import VersioningBehavior

with workflow.unsafe.imports_passed_through():
    from orderflow import activities


@workflow.defn(versioning_behavior=VersioningBehavior.PINNED)
class RestockWorkflow:
    @workflow.run
    async def run(self, batches: int) -> int:
        return await workflow.execute_activity(
            activities.import_stock,
            batches,
            start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=timedelta(seconds=4),
        )

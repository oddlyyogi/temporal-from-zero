"""Create the nightly sales report schedule."""

import asyncio

from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleCalendarSpec,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleRange,
    ScheduleSpec,
)

from orderflow.models import TASK_QUEUE
from orderflow.report import SalesReportWorkflow

ACTION = ScheduleActionStartWorkflow(
    SalesReportWorkflow.run, id="sales-report", task_queue=TASK_QUEUE
)
TWO_AM = ScheduleCalendarSpec(hour=[ScheduleRange(2)], minute=[ScheduleRange(0)])
NIGHTLY = ScheduleSpec(calendars=[TWO_AM], time_zone_name="UTC")


async def main():
    client = await Client.connect("localhost:7233")
    await client.create_schedule(
        "nightly-sales",
        Schedule(
            action=ACTION,
            spec=NIGHTLY,
            policy=SchedulePolicy(
                overlap=ScheduleOverlapPolicy.SKIP,
            ),
        ),
    )
    print("schedule nightly-sales created")


if __name__ == "__main__":
    asyncio.run(main())

"""Send a customer N purchases: python -m orderflow.simulate EMAIL N"""

import asyncio
import sys

from temporalio.client import Client

from orderflow.loyalty import LoyaltyWorkflow
from orderflow.models import TASK_QUEUE, LoyaltyAccount, Purchase


async def main(email, count):
    client = await Client.connect("localhost:7233")
    for n in range(1, count + 1):
        await client.start_workflow(
            LoyaltyWorkflow.run,
            LoyaltyAccount(email),
            id=f"loyalty-{email}",
            task_queue=TASK_QUEUE,
            start_signal="purchase",
            start_signal_args=[Purchase(f"sim-{n}", 12_000)],
        )
    print(f"sent {count} purchases for {email}")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], int(sys.argv[2])))

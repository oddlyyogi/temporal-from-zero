import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from orderflow import activities
from orderflow.models import Order
from orderflow.workflows import OrderWorkflow
from shop import services

STEPS = [
    activities.reserve_stock,
    activities.release_stock,
    activities.send_email,
]


@pytest.fixture(autouse=True)
def shop_in_tmp(tmp_path, monkeypatch):
    monkeypatch.setattr(services, "DATA", tmp_path)
    monkeypatch.setattr(services, "LEDGER", tmp_path / "ledger.jsonl")
    monkeypatch.setattr(services, "CHAOS", tmp_path / "chaos.json")


async def test_unapproved_order_expires_after_two_days():
    order = Order(
        "T-1", "sam@example.com", "LAMP-01", 12, 59988, "tok_visa", "1 Rd"
    )
    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = Worker(
            env.client,
            task_queue="test",
            workflows=[OrderWorkflow],
            activities=STEPS,
            activity_executor=ThreadPoolExecutor(4),
        )
        async with worker:
            start = await env.get_current_time()
            with pytest.raises(WorkflowFailureError) as failure:
                await env.client.execute_workflow(
                    OrderWorkflow.run,
                    order,
                    id=f"test-{uuid.uuid4()}",
                    task_queue="test",
                )
            assert "no approval within two days" in str(failure.value.cause)
            elapsed = await env.get_current_time() - start
            assert elapsed >= timedelta(days=2)


async def run_failing(order):
    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = Worker(
            env.client,
            task_queue="test",
            workflows=[OrderWorkflow],
            activities=STEPS,
            activity_executor=ThreadPoolExecutor(4),
        )
        async with worker:
            with pytest.raises(WorkflowFailureError) as failure:
                await env.client.execute_workflow(
                    OrderWorkflow.run,
                    order,
                    id=f"test-{uuid.uuid4()}",
                    task_queue="test",
                )
    return failure.value.cause


async def test_unpaid_invoice_gets_two_reminders():
    order = Order(
        "T-2", "sam@example.com", "LAMP-01", 1, 4999, "invoice", "1 Rd"
    )
    cause = await run_failing(order)
    assert "not paid in time" in str(cause)
    emails = [
        e["subject"] for e in services.entries() if e["kind"] == "email"
    ]
    reminder = "Reminder: please pay order T-2"
    cancelled = "Order cancelled: not paid in time"
    assert emails == [reminder, reminder, cancelled]

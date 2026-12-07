import dataclasses

from temporalio.testing import ActivityEnvironment

from orderflow.activities import import_stock
from orderflow.payments_api import ChargeRequest
from paymentsvc.service import take_payment


def test_import_stock_heartbeats_every_batch(ledger):
    env = ActivityEnvironment()
    beats = []
    env.on_heartbeat = lambda *details: beats.append(details[0])
    assert env.run(import_stock, 3) == 3
    assert beats == [1, 2, 3]


def test_import_stock_resumes_after_last_heartbeat(ledger):
    env = ActivityEnvironment()
    info = ActivityEnvironment.default_info()
    env.info = dataclasses.replace(info, heartbeat_details=[2])
    env.run(import_stock, 3)
    rows = ledger()
    batches = [e["batch"] for e in rows if e["kind"] == "stock"]
    assert batches == [3]


def test_take_payment_twice_charges_once(ledger):
    env = ActivityEnvironment()
    req = ChargeRequest("T-9", 4999, "tok_visa")
    first = env.run(take_payment, req)
    second = env.run(take_payment, req)
    assert first == second
    charges = [e for e in ledger() if e["kind"] == "charge"]
    assert len(charges) == 1

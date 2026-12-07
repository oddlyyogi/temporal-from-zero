"""The outside world of our shop: payments, warehouse, carrier and email.

Every call that changes something is appended to data/ledger.jsonl,
so we can always see what really happened. data/chaos.json makes a
service fail on purpose (see shop/chaos.py).
"""
import json
import os
import time
import uuid
from pathlib import Path

DATA = Path(os.environ.get("SHOP_DATA", "data"))
LEDGER = DATA / "ledger.jsonl"
CHAOS = DATA / "chaos.json"
SHIP_SECONDS = float(os.environ.get("SHIP_SECONDS", "4"))


class ServiceDown(Exception):
    """The service did not answer: trying again later may work."""


class CardDeclined(Exception):
    """The bank said no: trying again will never work."""


def record(kind, **fields):
    DATA.mkdir(exist_ok=True)
    entry = {"at": time.strftime("%H:%M:%S"), "kind": kind, **fields}
    with LEDGER.open("a") as f:
        f.write(json.dumps(entry) + "\n")
    return entry


def entries():
    if not LEDGER.exists():
        return []
    return [json.loads(line) for line in LEDGER.read_text().splitlines()]


def chaos(name):
    """True when a failure called `name` is armed (and uses one up)."""
    if not CHAOS.exists():
        return False
    armed = json.loads(CHAOS.read_text())
    left = armed.get(name, 0)
    if left == 0:
        return False
    if left > 0:
        armed[name] = left - 1
        CHAOS.write_text(json.dumps(armed))
    return True


def reserve(order_id, sku, qty):
    time.sleep(0.5)
    record("reserve", order=order_id, sku=sku, qty=qty)


def release(order_id, sku, qty):
    record("release", order=order_id, sku=sku, qty=qty)


def charge(order_id, amount_cents, card, key=None):
    time.sleep(0.5)
    if chaos("payments_down"):
        raise ServiceDown("payment gateway timed out")
    if card == "tok_declined":
        raise CardDeclined("card declined: insufficient funds")
    for e in entries():
        if key and e["kind"] == "charge" and e.get("key") == key:
            return e["payment"]
    payment = "pay_" + uuid.uuid4().hex[:8]
    record("charge", order=order_id, cents=amount_cents,
           payment=payment, key=key)
    if chaos("crash_after_charge"):
        print("*** power cut: charged, reply lost ***", flush=True)
        os._exit(1)
    return payment


def refund(order_id, payment, amount_cents):
    record("refund", order=order_id, cents=amount_cents, payment=payment)


def ship(order_id, address):
    if chaos("carrier_down"):
        raise ServiceDown("carrier API is down")
    time.sleep(SHIP_SECONDS)
    if chaos("power_cut"):
        print("*** power cut: the process dies right here ***", flush=True)
        os._exit(1)
    tracking = "trk_" + uuid.uuid4().hex[:8]
    record("ship", order=order_id, tracking=tracking, to=address)
    return tracking


def email(order_id, to, subject):
    record("email", order=order_id, to=to, subject=subject)


def receive_batch(n):
    """One batch of a long stock import from the supplier's feed."""
    time.sleep(0.5)
    if n % 10 == 0 and chaos("power_cut"):
        print(f"*** power cut during batch {n} ***", flush=True)
        os._exit(1)
    record("stock", order="restock", batch=n)

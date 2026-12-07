import time
from pathlib import Path

from temporalio import activity
from temporalio.exceptions import ApplicationError

from orderflow.models import (
    TASK_QUEUE,
    LoyaltyAccount,
    Order,
    Parcel,
    Purchase,
)
from shop import services

REPORTS = Path("reports")

@activity.defn
def reserve_stock(order: Order) -> None:
    services.reserve(order.order_id, order.sku, order.qty)


@activity.defn
def release_stock(order: Order) -> None:
    services.release(order.order_id, order.sku, order.qty)


@activity.defn
def charge_card(order: Order) -> str:
    info = activity.info()
    key = f"{info.workflow_run_id}-{info.activity_id}"
    activity.logger.info("charging %s cents", order.amount_cents)
    return services.charge(
        order.order_id, order.amount_cents, order.card, key=key
    )


@activity.defn
def refund_payment(order: Order, payment: str) -> None:
    services.refund(order.order_id, payment, order.amount_cents)


@activity.defn
def ship_order(order: Order) -> str:
    return services.ship(order.order_id, order.address)


@activity.defn
def send_email(order: Order, subject: str) -> None:
    services.email(order.order_id, order.email, subject)


@activity.defn
def import_stock(batches: int) -> int:
    details = activity.info().heartbeat_details
    done = details[0] if details else 0
    for n in range(done + 1, batches + 1):
        services.receive_batch(n)
        activity.heartbeat(n)
    return batches


@activity.defn
def verify_address(address: str) -> None:
    time.sleep(1)
    if not address.split()[0].isdigit():
        raise ApplicationError(
            f"no house number in {address!r}",
            type="InvalidAddress",
            non_retryable=True,
        )


@activity.defn
def pack_parcel(parcel: Parcel) -> None:
    time.sleep(2)
    services.record(
        "pack", order=parcel.order_id, parcel=parcel.number, qty=parcel.qty
    )


@activity.defn
def ship_parcel(parcel: Parcel) -> str:
    return services.ship(parcel.order_id, parcel.address)


@activity.defn
def email_parcel(parcel: Parcel, subject: str) -> None:
    services.email(parcel.order_id, parcel.email, subject)


@activity.defn
async def award_points(order: Order) -> None:
    client = activity.client()
    await client.start_workflow(
        "LoyaltyWorkflow",
        LoyaltyAccount(order.email, day_seconds=order.day_seconds),
        id=f"loyalty-{order.email}",
        task_queue=TASK_QUEUE,
        start_signal="purchase",
        start_signal_args=[Purchase(order.order_id, order.amount_cents)],
    )


@activity.defn
def tier_email(customer: str, tier: str) -> None:
    services.email("loyalty", customer, f"Welcome to {tier}")


@activity.defn
def sales_report(stamp: str) -> str:
    rows = services.entries()
    charged = sum(e["cents"] for e in rows if e["kind"] == "charge")
    refunded = sum(e["cents"] for e in rows if e["kind"] == "refund")
    count = sum(1 for e in rows if e["kind"] == "charge")
    line = f"{stamp}: {count} payments, ${charged / 100:.2f} charged, "
    line += f"${refunded / 100:.2f} refunded"
    REPORTS.mkdir(exist_ok=True)
    (REPORTS / f"sales-{stamp[:10]}.txt").write_text(line + "\n")
    return line

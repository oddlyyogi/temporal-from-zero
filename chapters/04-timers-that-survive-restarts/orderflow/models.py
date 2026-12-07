from dataclasses import dataclass

TASK_QUEUE = "orders"


@dataclass
class Order:
    order_id: str
    email: str
    sku: str
    qty: int
    amount_cents: int
    card: str
    address: str
    day_seconds: int = 24 * 60 * 60


@dataclass
class OrderStatus:
    order_id: str
    stage: str
    address: str
    approved_by: str | None = None

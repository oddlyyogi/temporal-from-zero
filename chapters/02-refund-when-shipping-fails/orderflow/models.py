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

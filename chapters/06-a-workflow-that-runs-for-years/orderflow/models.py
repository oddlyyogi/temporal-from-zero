from dataclasses import dataclass, field

TASK_QUEUE = "orders"
WAREHOUSE_QUEUE = "warehouse"
PARCEL_SIZE = 5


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
    express: bool = False


@dataclass
class OrderStatus:
    order_id: str
    stage: str
    address: str
    approved_by: str | None = None


@dataclass
class Parcel:
    order_id: str
    number: int
    qty: int
    address: str
    email: str
    day_seconds: int


def split_into_parcels(order: Order) -> list[Parcel]:
    sizes = [PARCEL_SIZE] * (order.qty // PARCEL_SIZE)
    if order.qty % PARCEL_SIZE:
        sizes.append(order.qty % PARCEL_SIZE)
    day = order.day_seconds
    return [
        Parcel(order.order_id, n, qty, order.address, order.email, day)
        for n, qty in enumerate(sizes, start=1)
    ]


@dataclass
class Purchase:
    order_id: str
    cents: int


@dataclass
class LoyaltyAccount:
    customer: str
    points: int = 0
    tier: str = "bronze"
    recent: list[str] = field(default_factory=list)
    day_seconds: float = 24 * 60 * 60

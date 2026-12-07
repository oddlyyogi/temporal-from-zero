from temporalio import activity

from orderflow.models import Order
from shop import services


@activity.defn
def reserve_stock(order: Order) -> None:
    services.reserve(order.order_id, order.sku, order.qty)


@activity.defn
def charge_card(order: Order) -> str:
    return services.charge(order.order_id, order.amount_cents, order.card)


@activity.defn
def ship_order(order: Order) -> str:
    return services.ship(order.order_id, order.address)


@activity.defn
def send_email(order: Order) -> None:
    services.email(order.order_id, order.email, "Your order has shipped")

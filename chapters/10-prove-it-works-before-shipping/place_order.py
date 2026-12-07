"""Place one order the simple way: four calls in a row."""

import sys

from shop import services

order_id = sys.argv[1]
services.reserve(order_id, "LAMP-01", 1)
payment = services.charge(order_id, 4999, "tok_visa")
tracking = services.ship(order_id, "12 Elm Street")
services.email(order_id, "sam@example.com", "Your order has shipped")
print(f"order {order_id}: paid {payment}, shipped {tracking}")

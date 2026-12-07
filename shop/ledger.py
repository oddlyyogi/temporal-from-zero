"""Print what really happened: python -m shop.ledger [order]"""

import sys

from shop.services import entries

only = sys.argv[1] if len(sys.argv) > 1 else None
rows = [e for e in entries() if not only or e["order"] == only]
for e in rows:
    rest = {k: v for k, v in e.items() if k not in ("at", "kind", "order")}
    detail = " ".join(f"{k}={v}" for k, v in rest.items() if v is not None)
    print(f"{e['at']}  {e['order']:<6} {e['kind']:<8} {detail}")
charged = sum(e["cents"] for e in rows if e["kind"] == "charge")
refunded = sum(e["cents"] for e in rows if e["kind"] == "refund")
print(f"charged ${charged / 100:.2f}, refunded ${refunded / 100:.2f}")

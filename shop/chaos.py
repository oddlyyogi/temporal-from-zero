"""Arm failures: python -m shop.chaos power_cut payments_down=3

A name alone fails once; name=N fails N times; name=-1 always fails;
no names clears everything.
"""

import json
import sys

from shop.services import CHAOS, DATA

armed = {}
for arg in sys.argv[1:]:
    name, _, times = arg.partition("=")
    armed[name] = int(times or 1)
DATA.mkdir(exist_ok=True)
CHAOS.write_text(json.dumps(armed))
print("chaos:", armed or "off")

"""The payments team's Nexus contract, shared with callers."""

from dataclasses import dataclass

import nexusrpc


@dataclass
class ChargeRequest:
    order_id: str
    cents: int
    card: str


@nexusrpc.service
class PaymentsService:
    check_card: nexusrpc.Operation[str, str]
    charge: nexusrpc.Operation[ChargeRequest, str]

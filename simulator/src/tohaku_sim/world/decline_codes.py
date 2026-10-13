"""Per-connector decline codes (docs/05 §3.5).

Each connector writes codes its own way: Kestrel uses text reasons, Heron uses
'category/reason', Ibis uses 2-digit codes. Group "unmapped" holds codes that the
gateway_status_map will not contain (docs/05 §10.3).
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class DeclineCode:
    connector: str
    group: str        # customer_card | issuer | fraud_suspect | authentication | technical | unmapped
    code: str
    message: str
    soft: bool = False

    @property
    def retryable(self) -> bool:
        return self.group == "technical" or (self.group == "issuer" and self.soft)


_ROWS = [
    # connector, group, code, message, soft
    ("kestrel", "customer_card", "Not enough balance", "Refused: Not enough balance", False),
    ("kestrel", "customer_card", "Expired Card", "Refused: Expired Card", False),
    ("kestrel", "customer_card", "Invalid Card Number", "Refused: Invalid Card Number", False),
    ("kestrel", "customer_card", "CVC Declined", "Refused: CVC Declined", False),
    ("kestrel", "issuer", "Do Not Honor", "Refused: Do Not Honor", True),
    ("kestrel", "issuer", "Issuer Unavailable", "Refused: Issuer Unavailable", True),
    ("kestrel", "issuer", "Restricted Card", "Refused: Restricted Card", False),
    ("kestrel", "fraud_suspect", "FRAUD", "Refused: FRAUD", False),
    ("kestrel", "authentication", "3D Not Authenticated", "Refused: 3D Not Authenticated", False),
    ("kestrel", "authentication", "Authentication required", "Refused: Authentication required", False),
    ("kestrel", "technical", "Acquirer Error", "Error: Acquirer Error", False),
    ("kestrel", "technical", "Timeout", "Error: Timeout", False),
    ("kestrel", "unmapped", "Refused 913", "Refused: 913", False),
    ("kestrel", "unmapped", "Refused 950", "Refused: 950", False),
    ("heron", "customer_card", "card_declined/insufficient_funds", "Your card has insufficient funds.", False),
    ("heron", "customer_card", "card_declined/expired_card", "Your card has expired.", False),
    ("heron", "customer_card", "card_declined/incorrect_number", "Your card number is incorrect.", False),
    ("heron", "customer_card", "card_declined/incorrect_cvc", "Your card's security code is incorrect.", False),
    ("heron", "issuer", "card_declined/do_not_honor", "Your card was declined.", True),
    ("heron", "issuer", "card_declined/try_again_later", "Your card was declined, try again later.", True),
    ("heron", "issuer", "card_declined/restricted_card", "Your card is restricted.", False),
    ("heron", "fraud_suspect", "card_declined/fraudulent", "Your card was declined.", False),
    ("heron", "authentication", "authentication_required/authentication_failed", "Authentication failed.", False),
    ("heron", "authentication", "authentication_required/card_not_enrolled", "Card not enrolled in 3D Secure.", False),
    ("heron", "technical", "api_error/processing_error", "An error occurred while processing your card.", False),
    ("heron", "technical", "api_error/acquirer_timeout", "The acquirer did not respond in time.", False),
    ("heron", "unmapped", "card_declined/reenter_transaction", "Please re-enter the transaction.", False),
    ("heron", "unmapped", "card_declined/unknown_q7", "Unknown decline.", False),
    ("ibis", "customer_card", "51", "Insufficient funds", False),
    ("ibis", "customer_card", "54", "Expired card", False),
    ("ibis", "customer_card", "14", "Invalid card number", False),
    ("ibis", "customer_card", "82", "Invalid CVV", False),
    ("ibis", "issuer", "05", "Do not honor", True),
    ("ibis", "issuer", "91", "Issuer unavailable", True),
    ("ibis", "issuer", "62", "Restricted card", False),
    ("ibis", "fraud_suspect", "59", "Suspected fraud", False),
    ("ibis", "authentication", "65", "Authentication failed", False),
    ("ibis", "authentication", "63", "Authentication required", False),
    ("ibis", "technical", "96", "System malfunction", False),
    ("ibis", "technical", "68", "Response received too late", False),
    ("ibis", "unmapped", "77", "Unknown response 77", False),
    ("ibis", "unmapped", "88", "Unknown response 88", False),
]

CATALOG: tuple[DeclineCode, ...] = tuple(DeclineCode(*row) for row in _ROWS)


def codes_for(connector: str, group: str) -> tuple[DeclineCode, ...]:
    return tuple(c for c in CATALOG if c.connector == connector and c.group == group)

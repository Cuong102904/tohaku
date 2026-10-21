"""Per-connector decline codes (docs/05 §3.5) and the error columns they produce (docs/05 §4.5).

Each connector writes codes its own way: Kestrel uses text reasons, Heron uses
'category/reason', Ibis uses 2-digit codes. Group "unmapped" holds codes that the
gateway_status_map will not contain (docs/05 §10.3).

Every code also has a connector-independent `reason`. The reason decides the unified
(Hyperswitch-wide) error: unified_code / unified_message and error_details.unified_details,
shaped like `ErrorDetails` in crates/diesel_models/src/payment_attempt.rs (commit 1592793).
Unmapped codes get Hyperswitch's fallback UE_9000 and no unified_details, because the
gateway_status_map lookup finds nothing for them.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class DeclineCode:
    connector: str
    group: str        # customer_card | issuer | fraud_suspect | authentication | technical | unmapped
    reason: str       # connector-independent meaning, key of UNIFIED
    code: str
    message: str
    soft: bool = False

    @property
    def retryable(self) -> bool:
        return self.group == "technical" or (self.group == "issuer" and self.soft)


@dataclass(frozen=True)
class UnifiedError:
    unified_code: str
    unified_message: str
    category: str | None              # gateway_status_map.error_category (ErrorCategory)
    standardised_code: str | None     # StandardisedCode, snake_case
    description: str | None
    user_guidance_message: str | None
    issuer_code: str | None           # ISO 8583 response code from the issuer; None when the issuer never answered


_PM = ("UE_1000", "Issue with Payment Method details")
_PSP = ("UE_3000", "Technical issue with PSP")
_TRY_BANK = "Something went wrong. Try again or contact your bank"
_OTHER_PM = "Try another payment method or contact your bank"

UNIFIED: dict[str, UnifiedError] = {
    "insufficient_funds": UnifiedError(*_PM, "issue_with_payment_method", "insufficient_funds",
                                       "Insufficient funds", _OTHER_PM, "51"),
    "expired_card": UnifiedError(*_PM, "issue_with_payment_method", "invalid_expiry_date",
                                 "Expired card", _OTHER_PM, "54"),
    "invalid_card_number": UnifiedError(*_PM, "processor_decline_incorrect_data", "invalid_card_number",
                                        "Invalid card number", "Check the card number and try again", "14"),
    "invalid_cvv": UnifiedError(*_PM, "processor_decline_incorrect_data", "invalid_cvv",
                                "Invalid CVV", "Check the security code and try again", "82"),
    "do_not_honor": UnifiedError(*_PSP, "soft_decline", "do_not_honor", "Do not honor", _TRY_BANK, "05"),
    "issuer_unavailable": UnifiedError(*_PSP, "soft_decline", "issuer_unavailable",
                                       "Issuer unavailable", _TRY_BANK, "91"),
    "restricted_card": UnifiedError(*_PM, "hard_decline", "card_not_supported_restricted",
                                    "Restricted card", _OTHER_PM, "62"),
    "suspected_fraud": UnifiedError(*_PM, "hard_decline", "suspected_fraud", "Suspected fraud", _OTHER_PM, "59"),
    "authentication_failed": UnifiedError(*_PM, "processor_decline_unauthorized", "authentication_failed",
                                          "3DS authentication failed", "Try again or contact your bank", None),
    "authentication_required": UnifiedError(*_PM, "processor_decline_unauthorized", "authentication_required",
                                            "3DS authentication required", "Try again or contact your bank", None),
    "acquirer_error": UnifiedError(*_PSP, "processor_downtime", "psp_acquirer_error",
                                   "Temporary acquirer internal error", _TRY_BANK, None),
    "timeout": UnifiedError(*_PSP, "processor_downtime", "transaction_timed_out",
                            "Transaction timed out", _TRY_BANK, None),
    # Not in gateway_status_map: Hyperswitch falls back to DEFAULT_UNIFIED_ERROR_CODE (crates/router/src/consts.rs).
    "unmapped": UnifiedError("UE_9000", "Something went wrong", None, None, None, None, None),
}

_ROWS = [
    # connector, group, reason, code, message, soft
    ("kestrel", "customer_card", "insufficient_funds", "Not enough balance", "Refused: Not enough balance", False),
    ("kestrel", "customer_card", "expired_card", "Expired Card", "Refused: Expired Card", False),
    ("kestrel", "customer_card", "invalid_card_number", "Invalid Card Number", "Refused: Invalid Card Number", False),
    ("kestrel", "customer_card", "invalid_cvv", "CVC Declined", "Refused: CVC Declined", False),
    ("kestrel", "issuer", "do_not_honor", "Do Not Honor", "Refused: Do Not Honor", True),
    ("kestrel", "issuer", "issuer_unavailable", "Issuer Unavailable", "Refused: Issuer Unavailable", True),
    ("kestrel", "issuer", "restricted_card", "Restricted Card", "Refused: Restricted Card", False),
    ("kestrel", "fraud_suspect", "suspected_fraud", "FRAUD", "Refused: FRAUD", False),
    ("kestrel", "authentication", "authentication_failed", "3D Not Authenticated", "Refused: 3D Not Authenticated", False),
    ("kestrel", "authentication", "authentication_required", "Authentication required",
     "Refused: Authentication required", False),
    ("kestrel", "technical", "acquirer_error", "Acquirer Error", "Error: Acquirer Error", False),
    ("kestrel", "technical", "timeout", "Timeout", "Error: Timeout", False),
    ("kestrel", "unmapped", "unmapped", "Refused 913", "Refused: 913", False),
    ("kestrel", "unmapped", "unmapped", "Refused 950", "Refused: 950", False),
    ("heron", "customer_card", "insufficient_funds", "card_declined/insufficient_funds",
     "Your card has insufficient funds.", False),
    ("heron", "customer_card", "expired_card", "card_declined/expired_card", "Your card has expired.", False),
    ("heron", "customer_card", "invalid_card_number", "card_declined/incorrect_number",
     "Your card number is incorrect.", False),
    ("heron", "customer_card", "invalid_cvv", "card_declined/incorrect_cvc",
     "Your card's security code is incorrect.", False),
    ("heron", "issuer", "do_not_honor", "card_declined/do_not_honor", "Your card was declined.", True),
    ("heron", "issuer", "issuer_unavailable", "card_declined/try_again_later",
     "Your card was declined, try again later.", True),
    ("heron", "issuer", "restricted_card", "card_declined/restricted_card", "Your card is restricted.", False),
    ("heron", "fraud_suspect", "suspected_fraud", "card_declined/fraudulent", "Your card was declined.", False),
    ("heron", "authentication", "authentication_failed", "authentication_required/authentication_failed",
     "Authentication failed.", False),
    ("heron", "authentication", "authentication_required", "authentication_required/card_not_enrolled",
     "Card not enrolled in 3D Secure.", False),
    ("heron", "technical", "acquirer_error", "api_error/processing_error",
     "An error occurred while processing your card.", False),
    ("heron", "technical", "timeout", "api_error/acquirer_timeout", "The acquirer did not respond in time.", False),
    ("heron", "unmapped", "unmapped", "card_declined/reenter_transaction", "Please re-enter the transaction.", False),
    ("heron", "unmapped", "unmapped", "card_declined/unknown_q7", "Unknown decline.", False),
    ("ibis", "customer_card", "insufficient_funds", "51", "Insufficient funds", False),
    ("ibis", "customer_card", "expired_card", "54", "Expired card", False),
    ("ibis", "customer_card", "invalid_card_number", "14", "Invalid card number", False),
    ("ibis", "customer_card", "invalid_cvv", "82", "Invalid CVV", False),
    ("ibis", "issuer", "do_not_honor", "05", "Do not honor", True),
    ("ibis", "issuer", "issuer_unavailable", "91", "Issuer unavailable", True),
    ("ibis", "issuer", "restricted_card", "62", "Restricted card", False),
    ("ibis", "fraud_suspect", "suspected_fraud", "59", "Suspected fraud", False),
    ("ibis", "authentication", "authentication_failed", "65", "Authentication failed", False),
    ("ibis", "authentication", "authentication_required", "63", "Authentication required", False),
    ("ibis", "technical", "acquirer_error", "96", "System malfunction", False),
    ("ibis", "technical", "timeout", "68", "Response received too late", False),
    ("ibis", "unmapped", "unmapped", "77", "Unknown response 77", False),
    ("ibis", "unmapped", "unmapped", "88", "Unknown response 88", False),
]

CATALOG: tuple[DeclineCode, ...] = tuple(DeclineCode(*row) for row in _ROWS)


def codes_for(connector: str, group: str) -> tuple[DeclineCode, ...]:
    return tuple(c for c in CATALOG if c.connector == connector and c.group == group)


def error_columns(code: DeclineCode, card_network: str) -> dict:
    """The five payment_attempt error columns for a declined attempt, consistent with `code`."""
    u = UNIFIED[code.reason]
    unified_details = None if u.category is None else {
        "category": u.category,
        "message": u.unified_message,
        "standardised_code": u.standardised_code,
        "description": u.description,
        "user_guidance_message": u.user_guidance_message,
        "recommended_action": None if code.retryable else "do_not_retry",
    }
    issuer_details = None if u.issuer_code is None else {
        "code": u.issuer_code,
        "message": u.description,
        "network_details": {"name": card_network, "advice_code": None, "advice_message": None},
    }
    return {
        "error_code": code.code,
        "error_message": code.message,
        "unified_code": u.unified_code,
        "unified_message": u.unified_message,
        "error_details": {
            "unified_details": unified_details,
            "issuer_details": issuer_details,
            "connector_details": {"code": code.code, "message": code.message, "reason": None},
        },
    }

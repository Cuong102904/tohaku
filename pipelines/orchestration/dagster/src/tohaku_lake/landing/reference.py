"""Pure parser and header validator for landing reference CSV snapshots."""

from __future__ import annotations

import csv
import io
from typing import Literal

from .common import RejectedFile, decode_utf8_text

ReferenceKind = Literal[
    "connector_cost",
    "business_calendar",
    "fx_rate",
    "mcc",
    "merchant_profile",
    "merchant_pricing",
]

EXPECTED_HEADERS: dict[ReferenceKind, tuple[str, ...]] = {
    # v2 (spec 2026-12-10 Lát A §3.3): one header for every connector; v1 files are rejected.
    "connector_cost": (
        "connector",
        "card_scheme",
        "region_type",
        "card_funding",
        "pricing_model",
        "expected_fee_pct",
        "interchange_pct",
        "scheme_fee_pct",
        "markup_pct",
        "expected_fixed_fee_minor",
        "fx_fee_pct",
        "chargeback_fee_minor",
        "currency",
        "settlement_delay_days",
        "new_merchant_delay_days",
        "day_cutoff_tz",
        "effective_from",
        "effective_to",
        "data_origin",
    ),
    "business_calendar": (
        "date",
        "is_business_day",
        "holiday_name",
        "data_origin",
    ),
    "fx_rate": (
        "rate_date",
        "base_currency",
        "quote_currency",
        "rate",
        "source",
        "data_origin",
    ),
    "mcc": (
        "mcc",
        "description",
        "mcc_group",
        "data_origin",
    ),
    "merchant_profile": (
        "merchant_id",
        "display_name",
        "mcc",
        "segment",
        "onboarded_on",
        "is_test",
        "effective_from",
        "effective_to",
        "data_origin",
    ),
    "merchant_pricing": (
        "merchant_id",
        "card_scheme",
        "region_type",
        "card_funding",
        "pricing_model",
        "blended_pct",
        "fixed_fee_minor",
        "currency",
        "fx_surcharge_pct",
        "chargeback_fee_minor",
        "refund_mdr_returned",
        "effective_from",
        "effective_to",
        "data_origin",
    ),
}


def parse_reference(kind: ReferenceKind, data: bytes) -> list[dict[str, str]]:
    """Validate and parse a landing reference CSV snapshot into a list of string dicts."""
    if kind not in EXPECTED_HEADERS:
        raise ValueError(f"unknown reference kind: {kind!r}")
    expected_header = EXPECTED_HEADERS[kind]

    text = decode_utf8_text(data)
    reader = csv.reader(io.StringIO(text, newline=""), strict=True)
    try:
        header = next(reader, None)
    except csv.Error as exc:
        raise RejectedFile("bad_header", f"malformed CSV header for {kind}") from exc

    if header is None or tuple(header) != expected_header:
        raise RejectedFile(
            "bad_header",
            f"expected header {expected_header} for {kind}, got {tuple(header) if header else ()}",
        )

    if text.count('"') % 2 != 0:
        raise RejectedFile("bad_structure", f"unclosed quote in {kind}")

    rows: list[dict[str, str]] = []
    try:
        for row_num, row in enumerate(reader, start=2):
            if len(row) != len(expected_header):
                raise RejectedFile(
                    "bad_structure",
                    f"{kind} row {row_num} has {len(row)} columns, expected {len(expected_header)}",
                )
            rows.append(dict(zip(expected_header, row, strict=True)))
    except csv.Error as exc:
        raise RejectedFile("bad_structure", f"malformed CSV row in {kind}") from exc
    return rows

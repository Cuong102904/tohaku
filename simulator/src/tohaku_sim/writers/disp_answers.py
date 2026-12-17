"""Independent answers for refund and dispute analytics (spec 2026-12-15-disp-analytics, sections 4.2, 5.3).

Computed from the OLTP events the simulator emits, never from SQL, so the platform marts can be
checked against a source that does not share their code:

* ``disp_refund_versions.csv`` / ``disp_dispute_versions.csv``: one row per row version (the INSERT,
  then each UPDATE merged onto the state of its key), the history the CDC feed should reproduce;
* ``settle/disp_chargeback_fee_expected.csv``: every ``chargeback_fee`` line of every delivered file
  (resends and late files included, after the planted faults: a dropped line is not there), with its
  delivery time and the line identity core.settlement_line keys on (Heron ``source_line_id``; Ibis and
  Kestrel ``batch_id|part|line_no``), so a reader can apply the as_of cut-off and the latest delivery.
"""

from __future__ import annotations

import csv
import os
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from tohaku_sim.ledger.events import Event
from tohaku_sim.ledger.money_events import SCHEMA_VERSION

REFUND_FILE = "disp_refund_versions.csv"
DISPUTE_FILE = "disp_dispute_versions.csv"
FEE_FILE = "disp_chargeback_fee_expected.csv"  # under answers/settle/

# (output column, source column): refund rows carry the key columns merchant_id and refund_id.
_REFUND_COLS = [
    ("merchant_id", "merchant_id"),
    ("refund_id", "refund_id"),
    ("payment_id", "payment_id"),
    ("attempt_id", "attempt_id"),
    ("connector", "connector"),
    ("merchant_connector_id", "merchant_connector_id"),
    ("currency", "currency"),
    ("refund_amount", "refund_amount"),
    ("refund_status", "refund_status"),
    ("refund_reason", "refund_reason"),
]
_DISPUTE_COLS = [
    ("dispute_id", "dispute_id"),
    ("connector_dispute_id", "connector_dispute_id"),
    ("merchant_id", "merchant_id"),
    ("payment_id", "payment_id"),
    ("attempt_id", "attempt_id"),
    ("connector", "connector"),
    ("merchant_connector_id", "merchant_connector_id"),
    ("dispute_currency", "dispute_currency"),
    ("dispute_amount", "dispute_amount"),
    ("dispute_stage", "dispute_stage"),
    ("dispute_status", "dispute_status"),
    ("connector_reason_code", "connector_reason_code"),
    ("challenge_required_by_utc", "challenge_required_by"),
]
_FEE_HEADER = [
    "schema_version",
    "connector",
    "connector_dispute_id",
    "fee_minor",
    "fee_currency",
    "settlement_date",
    "delivered_at_utc",
    "line_id",
]
# Physical line number of spec.lines[0] as the landing parser counts it: Ibis has 4 header records
# (RH, FH, SH, CH), Kestrel one CSV header row.
_FIRST_LINE_NO = {"ibis": 5, "kestrel": 2}

FeeLine = tuple[str, int, str, date, datetime, str]


def _cell(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return str(value)


def _write(path: Path, header: Sequence[str], rows: Sequence[Sequence[str]]) -> None:
    """Write ``rows`` into a temporary file, then swap it in, so a reader never sees half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)
    os.replace(tmp, path)


class DispCounter:
    """Collects every version of every refund and dispute of a backfill run."""

    def __init__(self) -> None:
        self._state: dict[tuple[str, str], dict[str, Any]] = {}
        self._refunds: list[list[str]] = []
        self._disputes: list[list[str]] = []

    def add(self, ev: Event) -> None:
        if ev.table not in ("refund", "dispute"):
            return
        ident = (ev.table, *ev.key.values())
        if ev.op == "insert":
            self._state[ident] = {**ev.values, **ev.key}
        elif ident in self._state:
            self._state[ident].update(ev.values)
        else:
            return  # an UPDATE with no known INSERT cannot form a full version
        state = self._state[ident]
        cols, rows = (
            (_REFUND_COLS, self._refunds)
            if ev.table == "refund"
            else (_DISPUTE_COLS, self._disputes)
        )
        rows.append(
            [str(SCHEMA_VERSION), *(_cell(state.get(src)) for _, src in cols), _cell(ev.at)]
        )

    def write(self, answers_dir: Path) -> None:
        v = ["schema_version"]
        _write(
            answers_dir / REFUND_FILE, [*v, *(c for c, _ in _REFUND_COLS), "at_utc"], self._refunds
        )
        _write(
            answers_dir / DISPUTE_FILE,
            [*v, *(c for c, _ in _DISPUTE_COLS), "at_utc"],
            self._disputes,
        )


def chargeback_fees(connector: str, specs: Sequence[Any]) -> list[FeeLine]:
    """``(connector_dispute_id, fee_minor, fee_currency, settlement_date, delivered_at, line_id)`` of the
    ``chargeback_fee`` lines in delivered file specs (Ibis ``FileSpec``, Kestrel ``FileSpec``,
    ``HeronFileSpec``)."""
    out: list[FeeLine] = []
    for spec in specs:
        # Truncated Ibis and Kestrel files render only the first N lines (raw lines count too).
        cut = getattr(spec, "truncate_after", None)
        for idx, ln in enumerate(spec.lines[:cut]):
            if ln.raw_override is not None:
                continue
            if connector == "heron":
                if ln.category == "fee":
                    out.append(
                        (
                            ln.source_id,
                            ln.fee_minor,
                            ln.currency,
                            spec.settlement_date,
                            spec.delivered_at,
                            ln.balance_transaction_id,
                        )
                    )
                continue
            if ln.event != "chargeback_fee":
                continue
            line_no = _FIRST_LINE_NO[connector] + idx
            if connector == "kestrel":  # fee columns are in VND (converted with the row rate)
                fee = (ln.fee_interchange or 0) + (ln.fee_scheme or 0) + (ln.fee_markup or 0)
                line_id = f"{ln.batch_number}|{spec.part}|{line_no}"
                out.append(
                    (
                        ln.transaction_id,
                        fee,
                        "VND",
                        spec.settlement_date,
                        spec.delivered_at,
                        line_id,
                    )
                )
            else:
                line_id = f"{spec.settlement_date.strftime('%Y%m%d')}|{spec.part}|{line_no}"
                out.append(
                    (
                        ln.transaction_id,
                        ln.fee_minor,
                        ln.currency,
                        spec.settlement_date,
                        spec.delivered_at,
                        line_id,
                    )
                )
    return out


def append_chargeback_fees(answers_dir: Path, connector: str, lines: Sequence[FeeLine]) -> Path:
    """Replace the rows of ``connector`` in ``answers/settle/disp_chargeback_fee_expected.csv``.

    Idempotent: re-running ``settle`` for one connector rewrites only its rows. Every delivered line is
    kept, a resend included: the reader picks the latest delivery per line identity.
    """
    path = answers_dir / "settle" / FEE_FILE
    kept: list[list[str]] = []
    if path.exists():
        with open(path, newline="", encoding="utf-8") as f:
            kept = [r for r in list(csv.reader(f))[1:] if r[1] != connector]
    rows = [
        [
            str(SCHEMA_VERSION),
            connector,
            dispute_id,
            str(fee),
            currency,
            day.isoformat(),
            _cell(at),
            line_id,
        ]
        for dispute_id, fee, currency, day, at, line_id in lines
    ]
    _write(path, _FEE_HEADER, sorted([*kept, *rows], key=lambda r: (r[1], r[2], r[6], r[7])))
    return path

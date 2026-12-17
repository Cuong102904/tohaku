"""Expected recon marts computed from the simulator's answer files only (spec 2026-12-13-recon-analytics §6).

Plain Python over ``answers/settle/<connector>/`` and the fx_rate file the simulator wrote to the landing
folder: no SQL, no import of the simulator, so a bug shared by core, the marts and this module would
need the same mistake written twice in two languages. Valid at one ``as_of``: the VN day of the last
file delivery (``recon_meta.json``), where the simulator's current file set is the one recon sees.
"""

from __future__ import annotations

import csv
import gzip
import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import ROUND_FLOOR, Decimal
from pathlib import Path

VN = timezone(timedelta(hours=7))
_DIFF_KIND = {
    "amount_diff": "amount",
    "fee_diff": "fee",
    "fee_downgrade": "fee_downgrade",
    "fx_diff": "fx",
}
_FILE_ONLY = {
    "missing_internal": "missing_internal",
    "duplicate_in_file": "duplicate",
    "duplicate_across_files": "duplicate",
}
_CONNECTORS = ("ibis", "kestrel", "heron")

Rates = dict[tuple[date, str], Decimal]


@dataclass(frozen=True)
class ExpectedEvent:
    connector: str
    event_type: str
    external_ref: str
    card_network: str
    currency: str
    event_date_vn: date
    due_date: date
    settlement_date: date | None
    status: str
    diff_type: str | None
    gross_vnd: int
    amount_diff_abs_vnd: int
    fee_diff_abs_vnd: int

    @property
    def is_open_break(self) -> bool:
        return self.status in ("missing_in_file", "matched_with_diff")

    @property
    def break_vnd(self) -> int:
        if self.status == "missing_in_file":
            return self.gross_vnd
        return self.amount_diff_abs_vnd + self.fee_diff_abs_vnd


@dataclass(frozen=True)
class ExpectedLine:
    connector: str
    event_type: str
    external_ref: str
    file_name: str
    status: str
    settlement_date: date
    delivered_date_vn: date
    gross_vnd: int


def last_delivery_vn(answers_dir: Path) -> date:
    meta = json.loads((answers_dir / "settle" / "recon_meta.json").read_text(encoding="utf-8"))
    return date.fromisoformat(meta["last_delivery_vn"])


def load_rates(landing_dir: Path) -> Rates:
    """``(rate_date, base_currency) -> rate`` to VND; a later file stamp overrides an earlier one."""
    rates: Rates = {}
    files = sorted((landing_dir / "reference" / "fx_rate").glob("fx_rate_*.csv"))
    if not files:
        raise FileNotFoundError(f"no fx_rate file under {landing_dir}/reference/fx_rate")
    for path in files:
        with open(path, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                if r["quote_currency"] == "VND":
                    rates[(date.fromisoformat(r["rate_date"]), r["base_currency"])] = Decimal(
                        r["rate"]
                    )
    return rates


def to_vnd(minor: int, currency: str, day: date, rates: Rates) -> int:
    """Whole VND: VND as is, else minor / 100 x rate, half up. A missing rate raises ``KeyError``."""
    if currency == "VND":
        return minor
    value = Decimal(minor) * rates[(day, currency)] / 100 + Decimal("0.5")
    return int(value.to_integral_value(rounding=ROUND_FLOOR))


def _day(text: str) -> date | None:
    return date.fromisoformat(text) if text else None


def _vn_day(utc_text: str) -> date:
    return (
        datetime.fromisoformat(utc_text.replace("Z", "+00:00"))
        .astimezone(UTC)
        .astimezone(VN)
        .date()
    )


def _read(path: Path) -> list[dict[str, str]]:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _connectors(settle_dir: Path) -> list[str]:
    return [c for c in _CONNECTORS if (settle_dir / c / "settlement_expected.csv.gz").exists()]


def expected_events(settle_dir: Path, as_of: date, rates: Rates) -> list[ExpectedEvent]:
    out: list[ExpectedEvent] = []
    for c in _connectors(settle_dir):
        breaks = {
            (b["event_type"], b["external_ref"]): b
            for b in _read(settle_dir / c / "recon_breaks.csv")
            if b["break_type"] in _DIFF_KIND or b["break_type"] == "missing_in_file"
        }
        for r in _read(settle_dir / c / "settlement_expected.csv.gz"):
            key = (r["event_type"], r["external_ref"])
            b = breaks.get(key)
            event_day = date.fromisoformat(r["vn_event_date"])
            due = date.fromisoformat(r["contract_due_date"] or r["due_date"])
            ccy = r["currency"]
            gross_vnd = to_vnd(int(r["gross_minor"]), ccy, event_day, rates)
            diff_type = None
            amount_diff = fee_diff = 0
            if not r["file_name"]:
                status = "missing_in_file" if due < as_of else "pending"
            elif b is not None and b["break_type"] in _DIFF_KIND:
                status, diff_type = "matched_with_diff", _DIFF_KIND[b["break_type"]]
                if b["expected_gross_minor"] and b["file_gross_minor"]:
                    amount_diff = abs(
                        to_vnd(int(b["file_gross_minor"]), ccy, event_day, rates)
                        - to_vnd(int(b["expected_gross_minor"]), ccy, event_day, rates)
                    )
                # Fees are written in the currency the file bills them in: Kestrel bills VND fees on
                # USD rows (simulator settle/kestrel.py, split_fee), every other file in the row's own.
                fee_ccy = "VND" if c == "kestrel" else ccy
                if b["expected_fee_minor"] or b["file_fee_minor"]:
                    fee_diff = to_vnd(
                        abs(int(b["file_fee_minor"] or 0) - int(b["expected_fee_minor"] or 0)),
                        fee_ccy,
                        event_day,
                        rates,
                    )
                if amount_diff and fee_diff:
                    diff_type = "both"
                if diff_type not in ("amount", "both"):
                    amount_diff = 0
                if diff_type not in ("fee", "fee_downgrade", "both"):
                    fee_diff = 0
            else:
                status = "matched"
            out.append(
                ExpectedEvent(
                    c,
                    r["event_type"],
                    r["external_ref"],
                    r["card_network"],
                    ccy,
                    event_day,
                    due,
                    _day(r["settlement_date"]),
                    status,
                    diff_type,
                    gross_vnd,
                    amount_diff,
                    fee_diff,
                )
            )
    return out


def expected_file_lines(settle_dir: Path, as_of: date, rates: Rates) -> list[ExpectedLine]:
    out: list[ExpectedLine] = []
    for c in _connectors(settle_dir):
        for b in _read(settle_dir / c / "recon_breaks.csv"):
            if b["break_type"] not in _FILE_ONLY:
                continue
            delivered = _vn_day(b["delivered_at_utc"])
            if delivered > as_of:
                continue
            settled = date.fromisoformat(b["settlement_date"])
            out.append(
                ExpectedLine(
                    c,
                    b["event_type"],
                    b["external_ref"],
                    b["file_name"],
                    _FILE_ONLY[b["break_type"]],
                    settled,
                    delivered,
                    to_vnd(int(b["file_gross_minor"]), b["currency"], settled, rates),
                )
            )
    return out


def age_band(days: int) -> str:
    return "0-2" if days <= 2 else "3-7" if days <= 7 else "8-30" if days <= 30 else ">30"


def expected_kpis(
    events: list[ExpectedEvent], lines: list[ExpectedLine], as_of: date
) -> dict[str, dict]:
    """Every cell of kpi_recon_01..05, keyed by the view's grain (the view columns, in order)."""
    k01: dict[tuple, list[int]] = defaultdict(lambda: [0, 0, 0, 0])
    k02: dict[tuple, int] = defaultdict(int)
    k03: dict[tuple, list[int]] = defaultdict(lambda: [0, 0])
    k04: dict[tuple, list[int]] = defaultdict(lambda: [0, 0])
    k05: dict[tuple, list] = defaultdict(list)
    for e in events:
        if e.due_date < as_of:
            cell = k01[(e.due_date, e.connector, e.event_type)]
            cell[0] += e.status == "matched"
            cell[1] += 1
            cell[2] += e.gross_vnd if e.status == "matched" else 0
            cell[3] += e.gross_vnd
        if e.is_open_break:
            kind = "missing_in_file" if e.status == "missing_in_file" else e.diff_type
            if e.status == "missing_in_file":
                k02[(e.connector, "missing_in_file")] += e.gross_vnd
            else:
                k02[(e.connector, "amount")] += e.amount_diff_abs_vnd
                k02[(e.connector, "fee")] += e.fee_diff_abs_vnd
            age = (as_of - e.due_date).days
            k03[(e.connector, age_band(age))][0] += 1
            k03[(e.connector, age_band(age))][1] += e.break_vnd
            k04[(e.due_date, e.connector, kind)][0] += 1
            k04[(e.due_date, e.connector, kind)][1] += e.break_vnd
        if e.status == "matched" and e.settlement_date is not None:
            k05[(e.event_date_vn.replace(day=1), e.connector, e.card_network)].append(e)
    for ln in lines:
        k02[(ln.connector, ln.status)] += ln.gross_vnd
        age = (as_of - ln.delivered_date_vn).days
        k03[(ln.connector, age_band(age))][0] += 1
        k03[(ln.connector, age_band(age))][1] += ln.gross_vnd
        k04[(ln.delivered_date_vn, ln.connector, ln.status)][0] += 1
        k04[(ln.delivered_date_vn, ln.connector, ln.status)][1] += ln.gross_vnd
    recon_05 = {}
    for key, evs in k05.items():
        days = sorted((e.settlement_date - e.event_date_vn).days for e in evs)
        recon_05[key] = (
            len(evs),
            sum(days) / len(days),
            days,
            sum((e.due_date - e.event_date_vn).days for e in evs) / len(evs),
            sum(e.settlement_date > e.due_date for e in evs) / len(evs),
        )
    return {
        "recon_01": {k: tuple(v) for k, v in k01.items()},
        "recon_02": dict(k02),
        "recon_03": {k: tuple(v) for k, v in k03.items()},
        "recon_04": {k: tuple(v) for k, v in k04.items()},
        "recon_05": recon_05,
    }


def rollback_settled_refs(answers_dir: Path) -> set[tuple[str, str, str]]:
    """``(connector, 'settled', external_ref)`` of the planted status rollbacks (docs/05 §4.7).

    The attempt reaches ``charged`` and then goes back to ``authorized``: the ledger settles it (first
    state reached), and CDC history carries both versions. A lake fed with the final OLTP row only
    (the test harness, not real CDC) never sees ``charged``. Read from ``orders_index.csv.gz`` (path per
    payment) and the money event ledger (``money_events/<day>.csv.gz``).
    """
    with gzip.open(answers_dir / "orders_index.csv.gz", "rt", encoding="utf-8", newline="") as fh:
        payments = {r["payment_id"] for r in csv.DictReader(fh) if r["path"] == "status_rollback"}
    refs: set[tuple[str, str, str]] = set()
    for path in sorted((answers_dir / "money_events").glob("*.csv.gz")):
        with gzip.open(path, "rt", encoding="utf-8", newline="") as fh:
            refs |= {
                (r["connector"], r["event_type"], r["external_ref"])
                for r in csv.DictReader(fh)
                if r["event_type"] == "settled" and r["payment_id"] in payments
            }
    return refs

"""Minimal fraud ground truth and daily fraud report files (spec 2026-12-10 Lát A §3.5, decisions/012).

Inputs are ledger rows only (``answers/money_events/``): ``settled`` gives the capture date and
amount, ``dispute_opened`` gives the dispute open date and the fraud-reason flag. Each payment draws
from its own stream keyed by ``sha256(payment_id)``, so labels do not move when the window or the
volume changes (``rng.py`` principle).
"""
from __future__ import annotations

import csv
import hashlib
import io
from collections.abc import Iterable
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta

from tohaku_sim.clock import VN_TZ
from tohaku_sim.config import FraudCfg
from tohaku_sim.ledger.money_events import parse_utc
from tohaku_sim.rng import Domain, random_string, rng_for

HEADER = (
    "report_id",
    "connector",
    "connector_transaction_id",
    "card_network",
    "report_date",
    "transaction_date",
    "fraud_type",
    "amount",
    "currency",
)
# Simulated code set (docs/05 §7.4 names no codes).
FRAUD_TYPES = ("card_not_present", "lost_stolen", "counterfeit", "account_takeover")
DELIVERY_HOUR_VN = 6
BAD_ROW_COUNT = 5


def payment_key(payment_id: str) -> int:
    """First 8 bytes of sha256(payment_id) as a non-negative int: the per-payment RNG index."""
    return int.from_bytes(hashlib.sha256(payment_id.encode("utf-8")).digest()[:8], "big")


@dataclass(frozen=True)
class Payment:
    """One payment as seen in the ledger, reduced to what fraud labelling needs."""

    payment_id: str
    merchant_id: str
    connector: str
    connector_transaction_id: str
    card_network: str
    currency: str
    amount_minor: int  # sum of settled amounts
    capture_date: date  # VN date of the first settled event
    dispute_open_date: date | None  # VN date of the first dispute_opened
    fraud_dispute: bool


@dataclass(frozen=True)
class FraudLabel:
    payment: Payment
    has_report: bool
    report_id: str
    report_date: date | None
    fraud_type: str
    note: str  # why a fraud payment has no report

    @property
    def has_dispute(self) -> bool:
        return self.payment.dispute_open_date is not None


def collect_payments(rows: Iterable[dict]) -> list[Payment]:
    """Fold ledger rows into payments that were settled; ordered by ``payment_id``."""
    settled: dict[str, dict] = {}
    disputes: dict[str, tuple[date, bool]] = {}
    for row in rows:
        pid = row["payment_id"]
        day = parse_utc(row["event_at_utc"]).astimezone(VN_TZ).date()
        if row["event_type"] == "settled":
            cur = settled.get(pid)
            if cur is None:
                settled[pid] = {"row": row, "day": day, "amount": int(row["amount_minor"])}
            else:
                cur["amount"] += int(row["amount_minor"])
                if day < cur["day"]:
                    cur["day"], cur["row"] = day, row
        elif row["event_type"] == "dispute_opened":
            fraud = row["is_fraud_reason"] == "true"
            prev = disputes.get(pid)
            disputes[pid] = (min(day, prev[0]), fraud or prev[1]) if prev else (day, fraud)
    out = []
    for pid in sorted(settled):
        s = settled[pid]
        r = s["row"]
        opened, fraud = disputes.get(pid, (None, False))
        out.append(
            Payment(
                payment_id=pid,
                merchant_id=r["merchant_id"],
                connector=r["connector"],
                connector_transaction_id=r["parent_ref"],
                card_network=r["card_network"],
                currency=r["currency"],
                amount_minor=s["amount"],
                capture_date=s["day"],
                dispute_open_date=opened,
                fraud_dispute=fraud,
            )
        )
    return out


def label_payment(p: Payment, cfg: FraudCfg, seed: int) -> FraudLabel | None:
    """Fraud label of one payment, or None when it is not in F = F_d ∪ F_nd."""
    rng = rng_for(seed, Domain.FRAUD, payment_key(p.payment_id))
    # Fixed draw order so every payment consumes the same draws whatever its branch.
    u_member, u_report = rng.random(2)
    delay_u = rng.random()
    fraud_type = FRAUD_TYPES[int(rng.integers(0, len(FRAUD_TYPES)))]
    report_id = f"frr_{random_string(rng, 20)}"
    if p.fraud_dispute:
        if u_report >= cfg.disputed_report_share:
            return FraudLabel(p, False, "", None, fraud_type, "not_reported")
    elif p.dispute_open_date is None and u_member < cfg.p_nd:
        pass
    else:
        return None
    lo, hi = cfg.report_delay_days
    if p.dispute_open_date is not None:
        hi = min(hi, (p.dispute_open_date - p.capture_date).days - 1)
        if hi < lo:
            return FraudLabel(p, False, "", None, fraud_type, "dispute_before_report_window")
    delay = lo + int(delay_u * (hi - lo + 1))
    return FraudLabel(p, True, report_id, p.capture_date + timedelta(days=delay), fraud_type, "")


def label_all(payments: Iterable[Payment], cfg: FraudCfg, seed: int) -> list[FraudLabel]:
    return [lab for p in payments if (lab := label_payment(p, cfg, seed)) is not None]


@dataclass(frozen=True)
class FraudFile:
    report_date: date
    rows: tuple[tuple[str, ...], ...]  # raw fields; a bad row may have fewer fields
    delivered_at: datetime  # aware
    kind: str  # normal, resend, late
    bad_rows: int = 0

    @property
    def file_name(self) -> str:
        return f"fraud_report_{self.report_date.isoformat()}.csv"


def report_row(lab: FraudLabel) -> tuple[str, ...]:
    p = lab.payment
    return (
        lab.report_id,
        p.connector,
        p.connector_transaction_id,
        p.card_network,
        lab.report_date.isoformat(),
        p.capture_date.isoformat(),
        lab.fraud_type,
        str(p.amount_minor),
        p.currency,
    )


def render_file(f: FraudFile) -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(HEADER)
    w.writerows(f.rows)
    return buf.getvalue().encode("utf-8")


def _delivery(day: date, late_days: int = 0) -> datetime:
    return datetime.combine(day + timedelta(days=1 + late_days), datetime.min.time(), VN_TZ).replace(
        hour=DELIVERY_HOUR_VN
    )


def build_fraud_files(labels: Iterable[FraudLabel], seed: int) -> list[FraudFile]:
    """One file per calendar day between the first and last report date, plus injected faults.

    Faults (§3.5): one identical resend, one file one day late, five extra bad rows (missing
    column or non-numeric ``amount``) spread over files. Bad rows are extra lines, so the
    expected reports are exactly the labelled ones.
    """
    reported = sorted((lab for lab in labels if lab.has_report), key=lambda lab: (lab.report_date, lab.report_id))
    if not reported:
        return []
    by_day: dict[date, list[tuple[str, ...]]] = {}
    for lab in reported:
        by_day.setdefault(lab.report_date, []).append(report_row(lab))
    first, last = reported[0].report_date, reported[-1].report_date
    files = [
        FraudFile(d, tuple(by_day.get(d, ())), _delivery(d), "normal")
        for d in (first + timedelta(days=i) for i in range((last - first).days + 1))
    ]
    rng = rng_for(seed, Domain.FRAUD, 0, 0)  # two-int key: never collides with a payment key
    non_empty = [i for i, f in enumerate(files) if f.rows]
    late_i, resend_i = (int(x) for x in rng.choice(non_empty, size=2, replace=len(non_empty) < 2))
    for _ in range(BAD_ROW_COUNT):
        i = int(rng.choice(non_empty))
        base = files[i].rows[0]
        bad = base[:-1] if rng.random() < 0.5 else (*base[:7], "12x34", base[8])
        bad = (f"frr_bad{random_string(rng, 17)}", *bad[1:])
        files[i] = replace(files[i], rows=(*files[i].rows, bad), bad_rows=files[i].bad_rows + 1)
    files[late_i] = replace(files[late_i], delivered_at=_delivery(files[late_i].report_date, 1), kind="late")
    resend = files[resend_i]
    files.append(replace(resend, delivered_at=resend.delivered_at + timedelta(hours=2), kind="resend"))
    return files


def fraud_file_events(files: Iterable[FraudFile]) -> list[tuple[str, str, str, int]]:
    """(file_name, kind, expected_outcome, quarantined_rows) per delivery, in delivery order."""
    return [
        (f.file_name, f.kind, "duplicate" if f.kind == "resend" else "loaded", 0 if f.kind == "resend" else f.bad_rows)
        for f in sorted(files, key=lambda f: (f.delivered_at, f.file_name))
    ]


def expected_reports(labels: Iterable[FraudLabel]) -> list[tuple[str, ...]]:
    return sorted(report_row(lab) for lab in labels if lab.has_report)


def report_without_dispute_share(labels: Iterable[FraudLabel]) -> float:
    reported = [lab for lab in labels if lab.has_report]
    return sum(not lab.has_dispute for lab in reported) / len(reported) if reported else 0.0


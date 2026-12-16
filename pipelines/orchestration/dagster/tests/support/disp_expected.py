"""Expected refund and dispute marts from the simulator's answer files only (spec 2026-12-15-disp-analytics
§4.2, §5.0, §5.2-5.4, §5.6).

Plain Python over ``answers/disp_*_versions.csv``, ``answers/settle/disp_chargeback_fee_expected.csv``,
the ledger ``answers/money_events/`` and the landing reference files (merchant_profile, fx_rate): no SQL,
no import of the simulator, so a rule shared by the dbt models and this module is written twice.
Rules mirrored from marts/disp/*.sql: versions with ``at_utc`` before 00:00 VN of ``as_of + 1``; the
current state is the last version, a milestone the first version reaching it.
"""

from __future__ import annotations

import csv
import gzip
import re
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from support.recon_expected import Rates, load_rates

_REASON_SQL = Path(__file__).resolve().parents[4] / "transform/dbt/models/core/dispute_reason.sql"
_CLOSED = (
    "dispute_won",
    "dispute_lost",
    "dispute_accepted",
    "dispute_expired",
    "dispute_cancelled",
)
_LOSS = ("dispute_lost", "dispute_accepted", "dispute_expired")
_CB_STAGES = ("dispute", "pre_arbitration")


def _read(path: Path) -> list[dict[str, str]]:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _ts(text: str) -> datetime | None:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC) if text else None


def _vn(ts: datetime | None) -> date | None:
    return (ts + timedelta(hours=7)).date() if ts else None


def _cutoff(as_of: date) -> datetime:
    return datetime(as_of.year, as_of.month, as_of.day, tzinfo=UTC) + timedelta(days=1, hours=-7)


def _month(d: date | None) -> date | None:
    return d.replace(day=1) if d else None


def _reasons() -> dict[tuple[str, str], tuple[str, bool]]:
    rows = re.findall(
        r"\('(\w+)', '([^']+)', '(\w+)', (true|false)\)", _REASON_SQL.read_text(encoding="utf-8")
    )
    return {(c, code): (cat, fraud == "true") for c, code, cat, fraud in rows}


def _profiles(landing_dir: Path) -> list[dict[str, str]]:
    # the latest snapshot holds the full SCD2 history
    files = sorted((landing_dir / "reference" / "merchant_profile").glob("merchant_profile_*.csv"))
    if not files:
        raise FileNotFoundError(
            f"no merchant_profile file under {landing_dir}/reference/merchant_profile"
        )
    return _read(files[-1])


def _profile(
    profiles: list[dict[str, str]], merchant_id: str, day: date | None
) -> dict[str, str] | None:
    for p in profiles:
        if (
            p["merchant_id"] == merchant_id
            and day is not None
            and date.fromisoformat(p["effective_from"]) <= day
            and (not p["effective_to"] or day < date.fromisoformat(p["effective_to"]))
        ):
            return p
    return None


def _is_test(profiles: list[dict[str, str]], merchant_id: str, day: date | None) -> bool:
    p = _profile(profiles, merchant_id, day)
    return p is not None and p["is_test"] == "true"


def _ledger(answers_dir: Path) -> list[dict[str, str]]:
    return [r for p in sorted((answers_dir / "money_events").glob("*.csv.gz")) for r in _read(p)]


def _vnd(minor: int | None, currency: str | None, day: date | None, rates: Rates) -> int | None:
    """``core`` conversion: VND as is, else round(minor x rate / 100); no rate gives None, like the SQL."""
    if minor is None:
        return None
    if currency == "VND":
        return minor
    rate = rates.get((day, currency)) if day else None
    if rate is None:
        return None
    return int((Decimal(minor) * rate / 100).quantize(Decimal(1), rounding=ROUND_HALF_UP))


def _versions(
    path: Path, key: tuple[str, ...], as_of: date
) -> dict[tuple[str, ...], list[dict[str, str]]]:
    # file order is the version order (source_lsn)
    cut = _cutoff(as_of)
    out: dict[tuple[str, ...], list[dict[str, str]]] = defaultdict(list)
    for r in _read(path):
        if _ts(r["at_utc"]) < cut:
            out[tuple(r[k] for k in key)].append(r)
    return out


def _first_at(versions: list[dict[str, str]], pred) -> datetime | None:
    return next((_ts(v["at_utc"]) for v in versions if pred(v)), None)


def _fees(answers_dir: Path, as_of: date) -> dict[tuple[str, str], tuple[int, str]]:
    """``(connector, connector_dispute_id) -> (fee_minor, fee_currency)`` as fct_dispute.sql sees it: files
    delivered before the cut-off; for Ibis and Kestrel only the latest file of a (batch, part), as
    core.settlement_line keeps it; per line identity the latest delivery; the lines of a dispute summed."""
    cut = _cutoff(as_of)
    rows = [
        r
        for r in _read(answers_dir / "settle" / "disp_chargeback_fee_expected.csv")
        if _ts(r["delivered_at_utc"]) < cut
    ]

    def file_key(r: dict[str, str]) -> tuple[str, str]:
        batch, part, _ = r["line_id"].split("|")
        return r["connector"], f"{batch}|{part}"

    latest_file: dict[tuple[str, str], datetime] = {}
    for r in rows:
        if r["connector"] != "heron":
            k = file_key(r)
            latest_file[k] = max(
                latest_file.get(k, _ts(r["delivered_at_utc"])), _ts(r["delivered_at_utc"])
            )
    lines: dict[tuple[str, str, str], dict[str, str]] = {}
    for r in sorted(rows, key=lambda r: _ts(r["delivered_at_utc"])):
        if r["connector"] != "heron" and _ts(r["delivered_at_utc"]) < latest_file[file_key(r)]:
            continue
        lines[(r["connector"], r["connector_dispute_id"], r["line_id"])] = r
    out: dict[tuple[str, str], tuple[int, str]] = {}
    for (connector, dispute, _), r in lines.items():
        prev = out.get((connector, dispute), (0, r["fee_currency"]))
        out[(connector, dispute)] = (prev[0] + int(r["fee_minor"]), prev[1])
    return out


def expected_facts(
    answers_dir: Path, as_of: date, landing_dir: Path | None = None
) -> tuple[list[dict], list[dict]]:
    """``(fct_refund, fct_dispute)`` rows without the ``_vnd`` columns. ``landing_dir`` defaults to the
    ``landing`` folder next to ``answers_dir``."""
    landing_dir = landing_dir or answers_dir.parent / "landing"
    profiles = _profiles(landing_dir)
    networks = {
        (r["merchant_id"], r["attempt_id"]): r["card_network"] or None for r in _ledger(answers_dir)
    }

    refunds = []
    for (merchant_id, refund_id), vs in _versions(
        answers_dir / "disp_refund_versions.csv", ("merchant_id", "refund_id"), as_of
    ).items():
        last = vs[-1]
        # the simulator's refund INSERT sets created_at to its event time (behavior/post_capture.py)
        created_at = _ts(vs[0]["at_utc"])
        success_at = _first_at(vs, lambda v: v["refund_status"] == "success")
        if _is_test(profiles, merchant_id, _vn(success_at or created_at)):
            continue
        p = _profile(profiles, merchant_id, _vn(success_at or created_at))
        refunds.append(
            {
                "refund_id": refund_id,
                "merchant_id": merchant_id,
                "payment_id": last["payment_id"],
                "attempt_id": last["attempt_id"],
                "connector": last["connector"],
                "merchant_connector_id": last["merchant_connector_id"],
                "card_network": networks.get((merchant_id, last["attempt_id"])),
                "mcc": p["mcc"] if p else None,
                "refund_reason": last["refund_reason"] or None,
                "refund_status": last["refund_status"],
                "created_date_vn": _vn(created_at),
                "refund_date_vn": _vn(success_at),
                "currency": last["currency"],
                "refund_amount_minor": int(last["refund_amount"]),
            }
        )

    fees = _fees(answers_dir, as_of)
    reasons = _reasons()

    disputes = []
    for (dispute_id,), vs in _versions(
        answers_dir / "disp_dispute_versions.csv", ("dispute_id",), as_of
    ).items():
        last = vs[-1]
        opened_at = _ts(vs[0]["at_utc"])
        stage_at = _first_at(vs, lambda v: v["dispute_stage"] in _CB_STAGES)
        closed_at = _first_at(vs, lambda v: v["dispute_status"] in _CLOSED)
        if _is_test(profiles, last["merchant_id"], _vn(opened_at)):
            continue
        category, fraud = reasons.get(
            (last["connector"], last["connector_reason_code"]), (None, None)
        )
        fee = fees.get((last["connector"], last["connector_dispute_id"])) if stage_at else None
        disputes.append(
            {
                "dispute_id": dispute_id,
                "connector_dispute_id": last["connector_dispute_id"],
                "merchant_id": last["merchant_id"],
                "payment_id": last["payment_id"],
                "attempt_id": last["attempt_id"],
                "connector": last["connector"],
                "card_network": networks.get((last["merchant_id"], last["attempt_id"])),
                "connector_reason_code": last["connector_reason_code"],
                "reason_category": category,
                "is_fraud": fraud,
                "dispute_stage": last["dispute_stage"],
                "dispute_status": last["dispute_status"],
                "challenge_required_by": _ts(last["challenge_required_by_utc"]),
                "opened_at": opened_at,
                "dispute_stage_at": stage_at,
                "closed_at": closed_at,
                "opened_date_vn": _vn(opened_at),
                "closed_date_vn": _vn(closed_at),
                "chargeback_month_vn": _month(_vn(stage_at)),
                "is_chargeback": stage_at is not None,
                "dispute_currency": last["dispute_currency"],
                "dispute_amount_minor": int(last["dispute_amount"]),
                "chargeback_fee_minor": fee[0] if fee else None,
                "fee_currency": fee[1] if fee else None,
                "fee_status": "not_applicable"
                if stage_at is None
                else ("from_file" if fee else "pending_file"),
            }
        )
    return refunds, disputes


def _ratio(num: int | None, den: int | None) -> float | None:
    return None if num is None or not den else num / den


def _sum(values: list[int | None]) -> int | None:
    present = [v for v in values if v is not None]
    return sum(present) if present else None


def expected_kpis(
    answers_dir: Path,
    as_of: date,
    warning: float = 0.0065,
    breach: float = 0.009,
    landing_dir: Path | None = None,
    skip_payments: frozenset[str] = frozenset(),
) -> dict[str, list[dict]]:
    """Rows of kpi_disp_01..05 and dispute_work_list, with the same grouping keys and columns.
    ``skip_payments``: ledger payments a final-row test harness cannot show as captured (the planted
    status rollbacks, docs/05 §4.7); real CDC carries them, so production callers pass nothing."""
    landing_dir = landing_dir or answers_dir.parent / "landing"
    refunds, disputes = expected_facts(answers_dir, as_of, landing_dir)
    rates = load_rates(landing_dir)
    profiles = _profiles(landing_dir)

    gmv: dict[tuple, int] = defaultdict(int)
    gmv_attempts: dict[tuple, set] = defaultdict(set)
    card_attempts: dict[tuple, set] = defaultdict(set)
    for e in _ledger(answers_dir):
        day = _vn(_ts(e["event_at_utc"]))
        if e["payment_id"] in skip_payments:
            continue
        if e["event_type"] != "settled" or day > as_of or _is_test(profiles, e["merchant_id"], day):
            continue
        gmv[(day, e["merchant_id"], e["currency"])] += int(e["amount_minor"])
        gmv_attempts[(day, e["merchant_id"], e["currency"])].add(e["attempt_id"])
        if e["card_network"]:
            card_attempts[(_month(day), e["merchant_id"], e["card_network"])].add(e["attempt_id"])

    k1: dict[tuple, list[int]] = defaultdict(lambda: [0, 0])
    for r in refunds:
        if r["refund_status"] == "success":
            acc = k1[
                (r["refund_date_vn"], r["merchant_id"], r["mcc"], r["refund_reason"], r["currency"])
            ]
            acc[0] += r["refund_amount_minor"]
            acc[1] += 1
    kpi1 = []
    for (day, merchant, mcc, reason, ccy), (amount, count) in k1.items():
        g = gmv.get((day, merchant, ccy))
        c = len(gmv_attempts[(day, merchant, ccy)]) if g is not None else None
        kpi1.append(
            {
                "refund_date_vn": day,
                "merchant_id": merchant,
                "mcc": mcc,
                "refund_reason": reason,
                "currency": ccy,
                "refund_amount_minor": amount,
                "gmv_minor": g,
                "refund_rate": _ratio(amount, g),
                "refund_count": count,
                "capture_count": c,
                "refund_count_rate": _ratio(count, c),
            }
        )

    chargebacks: dict[tuple, int] = defaultdict(int)
    for d in disputes:
        if d["is_chargeback"]:
            chargebacks[(d["chargeback_month_vn"], d["merchant_id"], d["card_network"])] += 1
    kpi2 = []
    for key in chargebacks.keys() | card_attempts.keys():
        cb, cap = chargebacks.get(key, 0), len(card_attempts.get(key, ()))
        rate = _ratio(cb, cap)
        level = (
            None
            if rate is None
            else "breach"
            if rate >= breach
            else "warning"
            if rate >= warning
            else "ok"
        )
        kpi2.append(
            {
                "chargeback_month_vn": key[0],
                "merchant_id": key[1],
                "card_network": key[2],
                "chargeback_count": cb,
                "capture_count": cap,
                "chargeback_rate": rate,
                "level": level,
            }
        )

    k3: dict[tuple, list[str]] = defaultdict(list)
    for d in disputes:
        if d["dispute_status"] in _CLOSED:
            k3[
                (
                    _month(d["closed_date_vn"]),
                    d["merchant_id"],
                    d["connector"],
                    d["reason_category"],
                )
            ].append(d["dispute_status"])
    kpi3 = []
    for (month, merchant, connector, category), statuses in k3.items():
        won, lost, accepted = (
            statuses.count(s) for s in ("dispute_won", "dispute_lost", "dispute_accepted")
        )
        kpi3.append(
            {
                "closed_month_vn": month,
                "merchant_id": merchant,
                "connector": connector,
                "reason_category": category,
                "won_count": won,
                "lost_count": lost,
                "accepted_count": accepted,
                "closed_count": len(statuses),
                "win_rate": _ratio(won, won + lost),
                "accept_rate": _ratio(accepted, len(statuses)),
            }
        )

    cut = _cutoff(as_of)
    work = [
        {
            "as_of": as_of,
            "dispute_id": d["dispute_id"],
            "connector_dispute_id": d["connector_dispute_id"],
            "merchant_id": d["merchant_id"],
            "connector": d["connector"],
            "dispute_stage": d["dispute_stage"],
            "reason_category": d["reason_category"],
            "dispute_currency": d["dispute_currency"],
            "dispute_amount_minor": d["dispute_amount_minor"],
            "dispute_amount_vnd": _vnd(
                d["dispute_amount_minor"],
                d["dispute_currency"],
                _vn(d["dispute_stage_at"] or d["opened_at"]),
                rates,
            ),
            "challenge_required_by": d["challenge_required_by"],
            "days_left": (_vn(d["challenge_required_by"]) - as_of).days,
        }
        for d in disputes
        if d["dispute_status"] == "dispute_opened"
        and d["challenge_required_by"] is not None
        and cut <= d["challenge_required_by"] < cut + timedelta(days=3)
    ]

    kpi4 = [
        {
            "as_of": as_of,
            "due_in_3d_count": len(work),
            "expired_count": sum(
                1
                for d in disputes
                if d["dispute_status"] == "dispute_expired"
                and _month(d["closed_date_vn"]) == _month(as_of)
            ),
        }
    ]

    k5: dict[tuple, list[dict]] = defaultdict(list)
    for d in disputes:
        if d["dispute_status"] in _LOSS:
            k5[(_month(d["closed_date_vn"]), d["merchant_id"], d["reason_category"])].append(d)
    kpi5 = []
    for (month, merchant, category), ds in k5.items():
        amounts = [
            _vnd(
                d["dispute_amount_minor"],
                d["dispute_currency"],
                _vn(d["dispute_stage_at"] or d["opened_at"]),
                rates,
            )
            for d in ds
        ]
        fees = [
            _vnd(d["chargeback_fee_minor"], d["fee_currency"], _vn(d["dispute_stage_at"]), rates)
            for d in ds
        ]
        total = _sum(amounts)
        kpi5.append(
            {
                "closed_month_vn": month,
                "merchant_id": merchant,
                "reason_category": category,
                # SQL sum() skips NULLs and is NULL only when every row is NULL
                "lost_amount_vnd": None if total is None else total + (_sum(fees) or 0),
                "chargeback_fee_vnd": _sum(fees),
                "fee_pending_count": sum(1 for d in ds if d["fee_status"] == "pending_file"),
                "dispute_count": len(ds),
            }
        )

    return {
        "kpi_disp_01": kpi1,
        "kpi_disp_02": kpi2,
        "kpi_disp_03": kpi3,
        "kpi_disp_04": kpi4,
        "kpi_disp_05": kpi5,
        "dispute_work_list": work,
    }

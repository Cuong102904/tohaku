"""The independent refund and dispute answers (tests/support/disp_expected.py) on a hand-made folder."""

from __future__ import annotations

import csv
import gzip
from datetime import date
from pathlib import Path

from support.disp_expected import expected_facts, expected_kpis

_REFUND = [
    "schema_version",
    "merchant_id",
    "refund_id",
    "payment_id",
    "attempt_id",
    "connector",
    "merchant_connector_id",
    "currency",
    "refund_amount",
    "refund_status",
    "refund_reason",
    "at_utc",
]
_DISPUTE = [
    "schema_version",
    "dispute_id",
    "connector_dispute_id",
    "merchant_id",
    "payment_id",
    "attempt_id",
    "connector",
    "merchant_connector_id",
    "dispute_currency",
    "dispute_amount",
    "dispute_stage",
    "dispute_status",
    "connector_reason_code",
    "challenge_required_by_utc",
    "at_utc",
]
_LEDGER = [
    "schema_version",
    "event_type",
    "connector",
    "external_ref",
    "parent_ref",
    "payment_id",
    "attempt_id",
    "merchant_id",
    "card_network",
    "card_funding",
    "issuer_country",
    "amount_minor",
    "currency",
    "event_at_utc",
    "authorized_at_utc",
]


def _csv(path: Path, header: list[str], rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "wt", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def _refund(rid: str, status: str, at: str, reason: str = "requested_by_customer") -> list[str]:
    return ["1", "m1", rid, "p_" + rid, "a1", "kestrel", "mca1", "VND", "5000", status, reason, at]


def _dispute(did: str, stage: str, status: str, deadline: str, at: str) -> list[str]:
    return [
        "1",
        did,
        "c_" + did,
        "m1",
        "p_" + did,
        "a1",
        "kestrel",
        "mca1",
        "VND",
        "7000",
        stage,
        status,
        "KST_FRAUD",
        deadline,
        at,
    ]


def _world(
    tmp_path: Path,
    refunds: list[list[str]],
    disputes: list[list[str]],
    fees: list[list[str]] = (),
) -> Path:
    answers = tmp_path / "answers"
    _csv(answers / "disp_refund_versions.csv", _REFUND, refunds)
    _csv(answers / "disp_dispute_versions.csv", _DISPUTE, disputes)
    _csv(
        answers / "settle" / "disp_chargeback_fee_expected.csv",
        [
            "schema_version",
            "connector",
            "connector_dispute_id",
            "fee_minor",
            "fee_currency",
            "settlement_date",
            "delivered_at_utc",
            "line_id",
        ],
        list(fees),
    )
    _csv(
        answers / "money_events" / "2026-04-01.csv.gz",
        _LEDGER,
        [
            [
                "2",
                "settled",
                "kestrel",
                "t1",
                "",
                "p1",
                "a1",
                "m1",
                "visa",
                "credit",
                "VN",
                "100000",
                "VND",
                "2026-04-01T03:00:00Z",
                "",
            ],
        ],
    )
    ref = tmp_path / "landing" / "reference"
    _csv(
        ref / "merchant_profile" / "merchant_profile_20260101.csv",
        [
            "merchant_id",
            "display_name",
            "mcc",
            "segment",
            "onboarded_on",
            "is_test",
            "effective_from",
            "effective_to",
            "data_origin",
        ],
        [["m1", "M1", "5411", "smb", "2026-01-01", "false", "2026-01-01", "", "simulated"]],
    )
    _csv(
        ref / "fx_rate" / "fx_rate_20260101.csv",
        ["rate_date", "base_currency", "quote_currency", "rate", "source", "data_origin"],
        [],
    )
    return answers


def test_cutoff_hides_future_versions(tmp_path):
    # success at 18:00 UTC on 04-10 is 01:00 VN on 04-11: after the 04-10 cut-off
    answers = _world(
        tmp_path,
        [
            _refund("r1", "pending", "2026-04-09T03:00:00Z"),
            _refund("r1", "success", "2026-04-10T18:00:00Z"),
        ],
        [],
    )
    (before,), _ = expected_facts(answers, date(2026, 4, 10))
    (after,), _ = expected_facts(answers, date(2026, 4, 11))
    assert (before["refund_status"], before["refund_date_vn"]) == ("pending", None)
    assert (after["refund_status"], after["refund_date_vn"]) == ("success", date(2026, 4, 11))


def test_first_success_date_kept(tmp_path):
    answers = _world(
        tmp_path,
        [
            _refund("r1", "pending", "2026-04-01T03:00:00Z"),
            _refund("r1", "success", "2026-04-01T05:00:00Z"),
            _refund("r1", "success", "2026-04-05T05:00:00Z", reason="other"),
        ],
        [],
    )
    (row,), _ = expected_facts(answers, date(2026, 4, 10))
    assert row["refund_date_vn"] == date(2026, 4, 1)
    (kpi,) = expected_kpis(answers, date(2026, 4, 10))["kpi_disp_01"]
    assert (kpi["refund_amount_minor"], kpi["gmv_minor"], kpi["refund_rate"]) == (
        5000,
        100000,
        0.05,
    )


def test_reset_deadline_used(tmp_path):
    # opened with a 04-30 deadline, reset at the chargeback to 04-12 10:00 VN
    answers = _world(
        tmp_path,
        [],
        [
            _dispute(
                "d1",
                "pre_dispute",
                "dispute_opened",
                "2026-04-30T00:00:00Z",
                "2026-04-01T03:00:00Z",
            ),
            _dispute(
                "d1", "dispute", "dispute_opened", "2026-04-12T03:00:00Z", "2026-04-05T03:00:00Z"
            ),
        ],
    )
    (row,) = expected_kpis(answers, date(2026, 4, 10))["dispute_work_list"]
    assert row["days_left"] == 2
    (k4,) = expected_kpis(answers, date(2026, 4, 10))["kpi_disp_04"]
    assert k4["due_in_3d_count"] == 1


def test_closed_set_includes_cancelled(tmp_path):
    answers = _world(
        tmp_path,
        [],
        [
            _dispute("d1", "pre_dispute", "dispute_opened", "", "2026-04-01T03:00:00Z"),
            _dispute("d1", "pre_dispute", "dispute_cancelled", "", "2026-04-03T03:00:00Z"),
        ],
    )
    (row,) = expected_kpis(answers, date(2026, 4, 10))["kpi_disp_03"]
    assert (row["closed_count"], row["accept_rate"], row["win_rate"]) == (1, 0.0, None)


def test_fee_pending_when_absent(tmp_path):
    answers = _world(
        tmp_path,
        [],
        [
            _dispute("d1", "dispute", "dispute_opened", "", "2026-04-01T03:00:00Z"),
            _dispute("d1", "dispute", "dispute_lost", "", "2026-04-03T03:00:00Z"),
        ],
    )
    _, (fact,) = expected_facts(answers, date(2026, 4, 10))
    assert (fact["fee_status"], fact["chargeback_fee_minor"]) == ("pending_file", None)
    (row,) = expected_kpis(answers, date(2026, 4, 10))["kpi_disp_05"]
    assert (row["fee_pending_count"], row["chargeback_fee_vnd"], row["lost_amount_vnd"]) == (
        1,
        None,
        7000,
    )


def _fee(fee: str, delivered: str, line_id: str = "7|1|2") -> list[str]:
    return ["1", "kestrel", "c_d1", fee, "VND", "2026-04-02", delivered, line_id]


_CB = [
    _dispute("d1", "dispute", "dispute_opened", "", "2026-04-01T03:00:00Z"),
    _dispute("d1", "dispute", "dispute_lost", "", "2026-04-03T03:00:00Z"),
]


def test_late_fee_pending_until_delivered(tmp_path):
    # delivered 18:00 UTC on 04-10 = 01:00 VN on 04-11
    answers = _world(tmp_path, [], _CB, [_fee("300", "2026-04-10T18:00:00Z")])
    _, (before,) = expected_facts(answers, date(2026, 4, 10))
    _, (after,) = expected_facts(answers, date(2026, 4, 11))
    assert (before["fee_status"], before["chargeback_fee_minor"]) == ("pending_file", None)
    assert (after["fee_status"], after["chargeback_fee_minor"]) == ("from_file", 300)


def test_resent_fee_line_uses_latest_delivery(tmp_path):
    fees = [
        _fee("300", "2026-04-02T03:00:00Z"),
        _fee("350", "2026-04-04T03:00:00Z"),
        _fee("20", "2026-04-04T03:00:00Z", line_id="7|1|3"),
    ]
    answers = _world(tmp_path, [], _CB, fees)
    _, (fact,) = expected_facts(answers, date(2026, 4, 10))
    assert fact["chargeback_fee_minor"] == 370
    (row,) = expected_kpis(answers, date(2026, 4, 10))["kpi_disp_05"]
    assert (row["chargeback_fee_vnd"], row["lost_amount_vnd"]) == (370, 7370)

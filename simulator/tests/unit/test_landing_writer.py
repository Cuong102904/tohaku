"""Unit tests for landing atomic writer, reference CSV exports, and settle RNG domain."""
from __future__ import annotations

import csv
import os
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from tohaku_sim.clock import VN_TZ
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.connector_cost import CONNECTOR_COST, IBIS_COST
from tohaku_sim.writers.landing import CONNECTOR_COST_COLUMNS, export_reference, write_atomic


def test_write_atomic_sets_mtime_and_leaves_no_tmp(tmp_path: Path) -> None:
    target = tmp_path / "ibis" / "STL-20251015.01.002.CSV"
    delivered_at = datetime(2025, 10, 15, 6, 0, tzinfo=VN_TZ).astimezone(UTC)
    payload = b"RH,2025-10-15,ibis,STL,002\n"

    write_atomic(target, payload, delivered_at)

    assert target.read_bytes() == payload
    assert list(target.parent.iterdir()) == [target]
    assert target.stat().st_mtime == pytest.approx(delivered_at.timestamp(), abs=1e-3)


def test_write_atomic_rejects_naive_datetime(tmp_path: Path) -> None:
    target = tmp_path / "ibis" / "STL-20251015.01.002.CSV"
    with pytest.raises(ValueError, match="timezone-aware"):
        write_atomic(target, b"data", datetime(2025, 10, 15, 6, 0))
    assert not target.exists()
    assert not target.with_suffix(".tmp").exists()


def test_reference_csv_columns(tmp_path: Path) -> None:
    as_of = date(2025, 10, 13)
    paths = export_reference(tmp_path, as_of)

    cost_path = tmp_path / "reference" / "connector_cost" / "connector_cost_20251013.csv"
    cal_path = tmp_path / "reference" / "business_calendar" / "business_calendar_20251013.csv"
    assert paths == [cost_path, cal_path]
    assert cost_path.is_file()
    assert cal_path.is_file()

    # No lingering .tmp files
    assert not list(tmp_path.rglob("*.tmp"))

    with open(cost_path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        cost_header = next(reader)
        cost_rows = list(reader)

    assert tuple(cost_header) == CONNECTOR_COST_COLUMNS
    assert cost_header[-1] == "data_origin"
    assert len(cost_rows) == len(CONNECTOR_COST)
    cost_rows = [r for r in cost_rows if r[0] == "ibis"]
    assert len(cost_rows) == len(IBIS_COST)
    by_scheme = {r[1]: dict(zip(cost_header, r, strict=True)) for r in cost_rows}
    assert by_scheme["Visa"]["data_origin"] == "reference_pattern"
    assert by_scheme["Mastercard"]["data_origin"] == "reference_pattern"
    assert by_scheme["Napas"]["data_origin"] == "simulated"
    assert by_scheme["JCB"]["data_origin"] == "simulated"
    assert {r["pricing_model"] for r in by_scheme.values()} == {"BLENDED"}
    assert {r["day_cutoff_tz"] for r in by_scheme.values()} == {"Asia/Ho_Chi_Minh"}
    assert all(r[2] == "" and r[3] == "" for r in cost_rows)

    with open(cal_path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        cal_header = next(reader)
        cal_rows = list(reader)

    assert cal_header == ["date", "is_business_day", "holiday_name", "data_origin"]
    expected_days = (date(2027, 12, 31) - date(2025, 10, 1)).days + 1
    assert len(cal_rows) == expected_days
    assert cal_rows[0][0] == "2025-10-01"
    assert cal_rows[-1][0] == "2027-12-31"
    by_date = {r[0]: r for r in cal_rows}
    assert by_date["2025-10-04"] == ["2025-10-04", "false", "", "simulated"]
    assert by_date["2026-04-30"] == ["2026-04-30", "false", "Reunification Day", "simulated"]
    assert by_date["2025-10-03"] == ["2025-10-03", "true", "", "simulated"]

    # Deterministic mtime (06:00 VN on as_of in UTC)
    expected_ts = datetime(2025, 10, 13, 6, 0, tzinfo=VN_TZ).astimezone(UTC).timestamp()
    assert os.stat(cost_path).st_mtime == pytest.approx(expected_ts, abs=1e-3)
    assert os.stat(cal_path).st_mtime == pytest.approx(expected_ts, abs=1e-3)


def test_settle_rng_domain_distinct_from_backfill() -> None:
    settle_draws = list(rng_for(42, Domain.SETTLE).random(5))
    assert settle_draws != list(rng_for(42, Domain.WORLD).random(5))
    assert settle_draws != list(rng_for(42, Domain.ARRIVALS).random(5))
    assert settle_draws != list(rng_for(42, Domain.ORDER).random(5))
    assert settle_draws == list(rng_for(42, Domain.SETTLE).random(5))


def _ledger_events(n: int, days: int, connector: str = "ibis") -> list:
    from tohaku_sim.settle.plan import LedgerEvent

    return [
        LedgerEvent(
            event_type="settled",
            connector=connector,
            external_ref=f"IBIS{i:013d}",
            parent_ref=f"IBIS{i:013d}",
            merchant_id="m_01",
            card_network="Visa",
            amount_minor=100_000 + i * 1_000,
            currency="VND",
            event_at_utc=datetime(2026, 3, 16 + (i % days), 4, 0, tzinfo=UTC),
            card_funding="credit",
            issuer_country="VN",
        )
        for i in range(n)
    ]


def _no_postgres(*_args, **_kwargs):
    raise AssertionError("settle must not open the OLTP (decisions/012)")


def test_settle_cli_needs_no_dsn_and_never_opens_postgres(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from tohaku_sim import cli

    monkeypatch.delenv("TOHAKU_OLTP_DSN", raising=False)
    monkeypatch.setattr(cli.psycopg, "connect", _no_postgres)
    monkeypatch.setattr(cli, "read_ledger_events", lambda answers_dir, connector: _ledger_events(25, 5, connector))
    monkeypatch.setattr(cli, "read_days", lambda answers_dir: iter(()))  # no fraud input
    assert cli.main(["settle", "--landing-dir", str(tmp_path / "landing"), "--answers-dir", str(tmp_path / "a")]) == 0


def test_settle_cli_truncate_and_refuse(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys) -> None:
    from tohaku_sim import cli

    monkeypatch.setattr(cli.psycopg, "connect", _no_postgres)
    monkeypatch.setattr(cli, "read_ledger_events", lambda answers_dir, connector: _ledger_events(25, 5, connector))
    monkeypatch.setattr(cli, "read_days", lambda answers_dir: iter(()))  # no fraud input

    landing = tmp_path / "landing"
    answers = tmp_path / "answers"
    answers.mkdir(parents=True)
    (answers / "run_info.csv").write_text("seed,config_hash\n42,abc\n", encoding="utf-8")
    # A reference file of S8 that --truncate must keep (spec 2026-12-10 Lát A §3.1).
    kept_ref = landing / "reference" / "fx_rate" / "fx_rate_20260101.csv"
    kept_ref.parent.mkdir(parents=True)
    kept_ref.write_text("keep", encoding="utf-8")

    assert cli.main(["settle", "--landing-dir", str(landing), "--answers-dir", str(answers)]) == 0
    assert list((landing / "ibis").glob("STL-*.CSV"))
    assert (landing / "reference" / "connector_cost" / "connector_cost_20260316.csv").is_file()
    assert (landing / "reference" / "business_calendar" / "business_calendar_20260316.csv").is_file()
    settle_dir = answers / "settle" / "ibis"
    for name in ("recon_breaks.csv", "file_events.csv", "settlement_expected.csv.gz", "scenarios.csv"):
        assert (settle_dir / name).is_file()

    # Refuses without --truncate
    capsys.readouterr()
    assert cli.main(["settle", "--landing-dir", str(landing), "--answers-dir", str(answers)]) == 2
    assert "--truncate" in capsys.readouterr().err

    # --truncate rewrites landing/ibis and answers/settle/ibis only
    stale = settle_dir / "stale.csv"
    stale.write_text("x", encoding="utf-8")
    assert cli.main(["settle", "--landing-dir", str(landing), "--answers-dir", str(answers), "--truncate"]) == 0
    assert not stale.exists()
    assert kept_ref.read_text(encoding="utf-8") == "keep"
    assert (answers / "run_info.csv").read_text(encoding="utf-8") == "seed,config_hash\n42,abc\n"


def test_settle_cli_all_deliveries_keeps_colliding_files(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from tohaku_sim import cli

    monkeypatch.setattr(cli, "read_ledger_events", lambda answers_dir, connector: _ledger_events(60, 10, connector))

    monkeypatch.setattr(cli, "read_days", lambda answers_dir: iter(()))  # no fraud input

    landing = tmp_path / "landing"
    answers = tmp_path / "answers"
    assert cli.main(
        ["settle", "--landing-dir", str(landing), "--answers-dir", str(answers), "--all-deliveries"]
    ) == 0

    delivered_files = sorted((landing / "ibis").rglob("STL-*.CSV"))
    kinds = {p.parent.name.split("_", 1)[1] for p in delivered_files}
    assert {"normal", "truncated", "full_after_truncated", "resend", "correction"} <= kinds
    names = [p.name for p in delivered_files]
    assert len(names) > len(set(names))



def test_settle_cli_connectors_subset_and_truncate_scope(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from tohaku_sim import cli

    monkeypatch.setattr(cli, "read_ledger_events", lambda answers_dir, connector: _ledger_events(60, 10, connector))
    monkeypatch.setattr(cli, "read_days", lambda answers_dir: iter(()))
    landing, answers = tmp_path / "landing", tmp_path / "answers"
    base = ["settle", "--landing-dir", str(landing), "--answers-dir", str(answers)]

    assert cli.main(base) == 0
    for c in ("ibis", "kestrel", "heron"):
        assert any((landing / c).iterdir()) and (answers / "settle" / c / "recon_breaks.csv").is_file()
    assert list((landing / "bank_statement").glob("bank_statement_*.csv"))
    assert (answers / "settle" / "bank" / "bank_expected.csv").is_file()

    def digest(root: Path) -> dict:
        return {str(p): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}

    heron_files, ibis_files = digest(landing / "heron"), digest(landing / "ibis")
    heron_ans, ibis_ans = digest(answers / "settle" / "heron"), digest(answers / "settle" / "ibis")
    bank = digest(landing / "bank_statement")
    kept = answers / "fraud" / "keep.csv"
    kept.parent.mkdir(parents=True, exist_ok=True)
    kept.write_text("x", encoding="utf-8")
    ref = landing / "reference" / "fx_rate" / "keep.csv"
    ref.parent.mkdir(parents=True, exist_ok=True)
    ref.write_text("x", encoding="utf-8")
    (answers / "settle" / "kestrel" / "stale.csv").write_text("x", encoding="utf-8")
    (landing / "bank_statement" / "stale.csv").write_text("x", encoding="utf-8")

    assert cli.main([*base, "--connectors", "kestrel", "--truncate"]) == 0
    assert not (answers / "settle" / "kestrel" / "stale.csv").exists()
    assert not (landing / "bank_statement" / "stale.csv").exists()
    assert digest(landing / "heron") == heron_files and digest(landing / "ibis") == ibis_files
    assert digest(answers / "settle" / "heron") == heron_ans and digest(answers / "settle" / "ibis") == ibis_ans
    assert digest(landing / "bank_statement") == bank  # same seed, same ledger: same statement
    assert kept.is_file() and ref.is_file()

    assert cli.main([*base, "--connectors", "nope"]) == 2

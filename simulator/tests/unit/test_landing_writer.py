"""Unit tests for landing atomic writer, reference CSV exports, and settle RNG domain."""
from __future__ import annotations

import csv
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from tohaku_sim.clock import VN_TZ
from tohaku_sim.rng import Domain, rng_for
from tohaku_sim.world.connector_cost import IBIS_COST
from tohaku_sim.writers.landing import export_reference, write_atomic


def test_write_atomic_sets_mtime_and_leaves_no_tmp(tmp_path: Path) -> None:
    target = tmp_path / "ibis" / "STL-20251015.01.002.CSV"
    delivered_at = datetime(2025, 10, 15, 6, 0, tzinfo=VN_TZ).astimezone(timezone.utc)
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

    assert cost_header == [
        "connector",
        "card_scheme",
        "region_type",
        "card_funding",
        "expected_fee_pct",
        "expected_fixed_fee_minor",
        "currency",
        "settlement_delay_days",
        "effective_from",
        "effective_to",
        "data_origin",
    ]
    assert len(cost_rows) == len(IBIS_COST)
    by_scheme = {r[1]: r for r in cost_rows}
    assert by_scheme["Visa"][10] == "reference_pattern"
    assert by_scheme["Mastercard"][10] == "reference_pattern"
    assert by_scheme["Napas"][10] == "simulated"
    assert by_scheme["JCB"][10] == "simulated"
    assert all(r[2] == "" and r[3] == "" for r in cost_rows)

    with open(cal_path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        cal_header = next(reader)
        cal_rows = list(reader)

    assert cal_header == ["date", "is_business_day", "holiday_name", "data_origin"]
    expected_days = (date(2026, 12, 31) - date(2025, 10, 1)).days + 1
    assert len(cal_rows) == expected_days
    assert cal_rows[0][0] == "2025-10-01"
    assert cal_rows[-1][0] == "2026-12-31"
    by_date = {r[0]: r for r in cal_rows}
    assert by_date["2025-10-04"] == ["2025-10-04", "false", "", "simulated"]
    assert by_date["2026-04-30"] == ["2026-04-30", "false", "Reunification Day", "simulated"]
    assert by_date["2025-10-03"] == ["2025-10-03", "true", "", "simulated"]

    # Deterministic mtime (06:00 VN on as_of in UTC)
    expected_ts = datetime(2025, 10, 13, 6, 0, tzinfo=VN_TZ).astimezone(timezone.utc).timestamp()
    assert os.stat(cost_path).st_mtime == pytest.approx(expected_ts, abs=1e-3)
    assert os.stat(cal_path).st_mtime == pytest.approx(expected_ts, abs=1e-3)


def test_settle_rng_domain_distinct_from_backfill() -> None:
    settle_draws = list(rng_for(42, Domain.SETTLE).random(5))
    assert settle_draws != list(rng_for(42, Domain.WORLD).random(5))
    assert settle_draws != list(rng_for(42, Domain.ARRIVALS).random(5))
    assert settle_draws != list(rng_for(42, Domain.ORDER).random(5))
    assert settle_draws == list(rng_for(42, Domain.SETTLE).random(5))


def test_settle_cli_requires_dsn(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from tohaku_sim.cli import main

    monkeypatch.delenv("TOHAKU_OLTP_DSN", raising=False)
    with pytest.raises(SystemExit) as exc:
        main(["settle", "--landing-dir", str(tmp_path / "landing"), "--answers-dir", str(tmp_path / "answers")])
    assert exc.value.code == 2


def test_settle_cli_truncate_and_refuse(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys) -> None:
    import contextlib

    from tohaku_sim import cli
    from tohaku_sim.settle.plan import Capture

    captures = [
        Capture(
            attempt_id=f"att_{i:03d}",
            connector_transaction_id=f"IBIS{i:013d}",
            merchant_id="m_01",
            amount_minor=100_000 + i * 1_000,
            currency="VND",
            card_network="Visa",
            captured_at_utc=datetime(2026, 3, 16 + (i % 5), 4, 0, tzinfo=timezone.utc).replace(tzinfo=None),
        )
        for i in range(25)
    ]

    @contextlib.contextmanager
    def _fake_connect(dsn: str):
        yield object()

    monkeypatch.setenv("TOHAKU_OLTP_DSN", "postgresql://fake/db")
    monkeypatch.setattr(cli.psycopg, "connect", _fake_connect)
    monkeypatch.setattr(cli, "read_ibis_captures", lambda conn: captures)

    landing = tmp_path / "landing"
    answers = tmp_path / "answers"
    answers.mkdir(parents=True)
    (answers / "run_info.csv").write_text("seed,config_hash\n42,abc\n", encoding="utf-8")
    # Stale reference file that should be cleared by --truncate
    stale_ref = landing / "reference" / "connector_cost" / "connector_cost_19990101.csv"
    stale_ref.parent.mkdir(parents=True)
    stale_ref.write_text("stale", encoding="utf-8")

    assert cli.main(["settle", "--landing-dir", str(landing), "--answers-dir", str(answers)]) == 0
    assert list((landing / "ibis").glob("STL-*.CSV"))
    assert (landing / "reference" / "connector_cost" / "connector_cost_20260316.csv").is_file()
    assert (landing / "reference" / "business_calendar" / "business_calendar_20260316.csv").is_file()
    assert (answers / "recon_breaks.csv").is_file()
    assert (answers / "file_events.csv").is_file()
    assert (answers / "settlement_expected.csv.gz").is_file()

    # Refuses without --truncate
    capsys.readouterr()
    assert cli.main(["settle", "--landing-dir", str(landing), "--answers-dir", str(answers)]) == 2
    assert "--truncate" in capsys.readouterr().err

    # --truncate removes stale reference/ibis/settle answers, keeps run_info.csv
    assert cli.main(["settle", "--landing-dir", str(landing), "--answers-dir", str(answers), "--truncate"]) == 0
    assert not stale_ref.exists()
    assert (answers / "run_info.csv").read_text(encoding="utf-8") == "seed,config_hash\n42,abc\n"


def test_settle_cli_all_deliveries_keeps_colliding_files(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import contextlib

    from tohaku_sim import cli
    from tohaku_sim.settle.plan import Capture

    captures = [
        Capture(
            attempt_id=f"att_{i:03d}",
            connector_transaction_id=f"IBIS{i:013d}",
            merchant_id="m_01",
            amount_minor=100_000 + i * 1_000,
            currency="VND",
            card_network="Visa",
            captured_at_utc=datetime(2026, 3, 16 + (i % 10), 4, 0, tzinfo=timezone.utc).replace(tzinfo=None),
        )
        for i in range(60)
    ]

    @contextlib.contextmanager
    def _fake_connect(dsn: str):
        yield object()

    monkeypatch.setenv("TOHAKU_OLTP_DSN", "postgresql://fake/db")
    monkeypatch.setattr(cli.psycopg, "connect", _fake_connect)
    monkeypatch.setattr(cli, "read_ibis_captures", lambda conn: captures)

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


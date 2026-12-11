"""Integration tests for core.bank_statement_line and core.recon_bank_batch (Lát B Task 13).

Ibis payout batches are seeded as STL files (batch_ref = STL name of part 01, batch_id = its date);
bank statement files are ingested through the real landing path. Kestrel and Heron refs are only
parsed (no such batches exist here, so those lines stay unidentified), which is enough to check the
per-counterparty batch_ref split. Requires the lake stack (marker ``lake``).
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest
from test_dbt_recon_history import (
    SETTINGS,
    _dbt,
    _ingest_stl,
    _insert_attempt,
    _sb_line,
    _seed_refs,
    _write_file,
)
from test_dbt_recon_history import (
    recon_env as _recon_env,
)

from tohaku_lake import trino
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

recon_env = _recon_env  # reuse the fixture of the recon history tests

HEADER = "statement_date,value_date,amount,currency,counterparty,description"


def _stl_name(batch_id: str) -> str:
    return f"STL-{batch_id}.01.002.CSV"


def _ingest_batch(lake, catalog, root, batch_id: str, payout: int) -> None:
    day = datetime.strptime(batch_id, "%Y%m%d").replace(tzinfo=UTC)
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        f"b{batch_id}",
        batch_id=batch_id,
        part=1,
        sb_raw_lines=[
            _sb_line(f"tx_{batch_id}", gross=str(payout), fee="0"),
            _sb_line(
                f"payout_{batch_id}", event_code="I0400", direction="DR", gross=str(payout), fee="0"
            ),
        ],
        sf=(payout, payout, 0),
        delivered_at=day - timedelta(hours=1),
        ingested_at=day,
    )


def _ingest_statement(lake, catalog, root, day: str, rows: list[str]) -> None:
    delivered = datetime.fromisoformat(day).replace(hour=9, tzinfo=UTC)
    path = _write_file(
        root / "bank_statement" / f"bank_statement_{day}.csv",
        ("\n".join([HEADER, *rows]) + "\n").encode(),
        delivered,
    )
    res = ingest_file(catalog, lake.raw_namespace, root, path, delivered + timedelta(minutes=1))
    assert res.status == "loaded", res


def _build(lake, target_dir, as_of: str) -> None:
    _dbt(
        lake,
        target_dir,
        "build",
        "--select",
        "tag:recon",
        variables={"as_of": as_of, "ci_guards": True},
    )


def _batches(lake) -> dict[str, tuple]:
    rows = trino.query(
        "SELECT batch_id, status, diff_minor, statement_amount_minor "
        f"FROM {qualified('core', 'recon_bank_batch', lake.prefix)}",
        SETTINGS.trino_url,
    )
    return {r[0]: tuple(r[1:]) for r in rows}


def _table(lake, name: str) -> list[tuple]:
    return sorted(
        trino.query(f"SELECT * FROM {qualified('core', name, lake.prefix)}", SETTINGS.trino_url),
        key=repr,
    )


def _history(lake) -> list[tuple]:
    return trino.query(
        "SELECT subject_key, status, as_of "
        f"FROM {qualified('core', 'recon_status_history', lake.prefix)} "
        "WHERE subject = 'bank_batch' ORDER BY as_of, subject_key",
        SETTINGS.trino_url,
    )


def test_bank_statement_matching_history_and_idempotence(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 4, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_1",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    payouts = {
        "20260406": 100_000,  # matched
        "20260407": 200_000,  # statement is 11.000 short (transfer fee deducted)
        "20260408": 300_000,  # merged with the next batch in one transfer
        "20260409": 400_000,
        "20260413": 500_000,  # never reaches the bank
        "20260414": 600_001,  # statement description unreadable, amount unique
    }
    for batch_id, payout in payouts.items():
        _ingest_batch(lake, catalog, root, batch_id, payout)
    ibis = lambda batch_id: f"IBIS {_stl_name(batch_id)}"  # noqa: E731
    _ingest_statement(
        lake,
        catalog,
        root,
        "2026-04-06",
        [f"2026-04-06,2026-04-06,100000,VND,IBIS,{ibis('20260406')}"],
    )
    _ingest_statement(
        lake,
        catalog,
        root,
        "2026-04-07",
        [f"2026-04-07,2026-04-07,189000,VND,IBIS,{ibis('20260407')}"],
    )
    _ingest_statement(
        lake,
        catalog,
        root,
        "2026-04-09",
        [f"2026-04-09,2026-04-09,700000,VND,IBIS,{ibis('20260408')}+{_stl_name('20260409')}"],
    )
    _ingest_statement(
        lake,
        catalog,
        root,
        "2026-04-14",
        [
            "2026-04-14,2026-04-14,600001,VND,IBIS,IBIS STL-2026",
            # Refs of the other counterparties: parsed per counterparty, no such batches exist.
            "2026-04-14,2026-04-14,12345,VND,KESTREL,KESTREL 12+13",
            "2026-04-14,2026-04-14,23456,USD,HERON,HERON po_20260406_USD",
            "2026-04-14,2026-04-14,34567,VND,IBIS,garbage",
        ],
    )

    # Run 1, as_of 04-14: the batch of 04-13 is due 04-14, so it is still pending.
    _build(lake, target_dir, "2026-04-14")
    got = _batches(lake)
    assert got == {
        "20260406": ("matched", 0, 100_000),
        "20260407": ("amount_diff", -11_000, 189_000),
        "20260408": ("merged", 0, 700_000),
        "20260409": ("merged", 0, 700_000),
        "20260413": ("pending", None, None),
        "20260414": ("matched_by_amount", 0, 600_001),
    }
    lines = {
        r[0]: r[1:]
        for r in trino.query(
            "SELECT description, batch_refs, batch_ids, ref_status "
            f"FROM {qualified('core', 'bank_statement_line', lake.prefix)}",
            SETTINGS.trino_url,
        )
    }
    assert lines["KESTREL 12+13"] == (["12", "13"], ["12", "13"], "unidentified")
    assert lines["HERON po_20260406_USD"][0] == ["po_20260406_USD"]
    merged_desc = f"{ibis('20260408')}+{_stl_name('20260409')}"
    assert lines[merged_desc] == (
        [_stl_name("20260408"), _stl_name("20260409")],
        ["20260408", "20260409"],
        "identified",
    )
    assert lines["IBIS STL-2026"][2] == "matched_by_amount"
    assert lines["garbage"][0] is None and lines["garbage"][2] == "unidentified"

    hist1 = _history(lake)
    assert len(hist1) == 6

    # Same as_of again: identical tables, no new history rows (idempotent).
    tables_before = {t: _table(lake, t) for t in ("bank_statement_line", "recon_bank_batch")}
    _build(lake, target_dir, "2026-04-14")
    assert {t: _table(lake, t) for t in tables_before} == tables_before
    assert _history(lake) == hist1

    # as_of 04-15: the batch of 04-13 is overdue -> exactly one new history row.
    _build(lake, target_dir, "2026-04-15")
    assert _batches(lake)["20260413"] == ("missing_in_bank", None, None)
    hist2 = _history(lake)
    assert hist2[: len(hist1)] == hist1
    assert hist2[-1] == ("ibis|20260413|VND", "missing_in_bank", date(2026, 4, 15))
    assert len(hist2) == 7


def test_unreadable_amount_not_unique_is_unidentified(recon_env) -> None:
    lake, catalog, root, target_dir = recon_env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 4, 1, 0, 0, tzinfo=UTC))
    _insert_attempt(
        lake,
        attempt_id="att_1",
        connector_transaction_id="tx_1",
        modified_at_utc=datetime(2026, 4, 1, 3, 0, tzinfo=UTC),
        source_lsn=100,
    )
    _ingest_batch(lake, catalog, root, "20260415", 700_000)
    _ingest_batch(lake, catalog, root, "20260416", 700_000)
    _ingest_statement(
        lake, catalog, root, "2026-04-16", ["2026-04-16,2026-04-16,700000,VND,IBIS,IBIS STL-2026"]
    )
    _build(lake, target_dir, "2026-04-16")
    status = trino.query(
        f"SELECT ref_status, matched_batch_id FROM {qualified('core', 'bank_statement_line', lake.prefix)}",
        SETTINGS.trino_url,
    )
    assert status == [("unidentified", None)]
    assert {k: v[0] for k, v in _batches(lake).items()} == {
        "20260415": "pending",
        "20260416": "pending",
    }

"""core.money_event and multi-event reconciliation (spec 2026-12-10 Lát A §5.2, §5.3; decisions/011).

CDC rows are written straight into ``events.<table>`` (same columns as the sink + events load), so
each case controls versions and ``source_lsn`` exactly.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
import yaml
from integration.test_dbt_recon import (
    DBT_PROJECT,
    SETTINGS,
    _assert_recon_matches_full_refresh,
    _dbt,
    _default_connector_cost_csv,
    _ingest_stl,
    _run_recon_build,
    _seed_refs,
    _sql_literal,
    _trino_ts_utc_literal,
    _write_file,
)
from integration.test_dbt_settlement import _sb_line
from support.lake import LakeFixture
from support.runid import new_run_id

from tohaku_lake import trino
from tohaku_lake.landing.ingest import ingest_file
from tohaku_lake.landing.store import ensure_tables, rest_catalog
from tohaku_lake.sources import qualified

pytestmark = pytest.mark.lake

CDC_TABLES = ("payment_attempt", "captures", "refund", "dispute", "merchant_connector_account")
_META_COLUMNS = (
    ("op", "varchar"),
    ("is_deleted", "boolean"),
    ("source_lsn", "bigint"),
    ("source_ts", "timestamp(6)"),
    ("source_txid", "bigint"),
    ("source_snapshot", "varchar"),
    ("kafka_offset", "bigint"),
    ("kafka_ts", "timestamp(6) with time zone"),
    ("raw_snapshot_id", "bigint"),
    ("raw_committed_at", "timestamp(6) with time zone"),
    ("events_loaded_at", "timestamp(6) with time zone"),
)


def _type_map(table: str) -> list[dict]:
    doc = yaml.safe_load((DBT_PROJECT / "type_maps" / f"{table}.yml").read_text(encoding="utf-8"))
    return doc["sources"][0]["tables"][0]["meta"]["type_map"]


def _literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, datetime):
        return f"TIMESTAMP '{value.astimezone(UTC).replace(tzinfo=None).isoformat(sep=' ')}'"
    return _sql_literal(str(value))


class Cdc:
    """Writes CDC versions into ``events.<table>`` with an increasing ``source_lsn``."""

    def __init__(self, lake: LakeFixture) -> None:
        self.ns = lake.namespaces[1]
        self.lsn = 0
        self.types = {t: {c["name"]: c["target_type"] for c in _type_map(t)} for t in CDC_TABLES}
        for table, cols in self.types.items():
            ddl = ", ".join(f'"{n}" {t}' for n, t in [*cols.items(), *_META_COLUMNS])
            trino.execute(
                f"CREATE TABLE IF NOT EXISTS iceberg.{self.ns}.{table} ({ddl})", SETTINGS.trino_url
            )

    def put(self, table: str, at: datetime, **values: object) -> int:
        self.lsn += 10
        row = {"modified_at": at, "created_at": at, **values}
        unknown = set(row) - set(self.types[table])
        assert not unknown, f"{table} has no column(s) {unknown}"
        ts = _trino_ts_utc_literal(at)
        meta = {
            "op": "u",
            "is_deleted": False,
            "source_lsn": self.lsn,
            "source_ts": at,
            "source_txid": 1,
            "source_snapshot": "false",
            "kafka_offset": self.lsn,
            "raw_snapshot_id": 1,
        }
        cols = [*row, *meta, "kafka_ts", "raw_committed_at", "events_loaded_at"]
        vals = [*(_literal(v) for v in row.values()), *(_literal(v) for v in meta.values())]
        vals += [f"CAST('{ts}' AS timestamp(6) with time zone)"] * 3
        trino.execute(
            f"INSERT INTO iceberg.{self.ns}.{table} ({', '.join(cols)}) VALUES ({', '.join(vals)})",
            SETTINGS.trino_url,
        )
        return self.lsn

    def attempt(self, attempt_id: str, at: datetime, **values: object) -> int:
        base = {
            "payment_id": f"pay_{attempt_id}",
            "merchant_id": "m_1",
            "attempt_id": attempt_id,
            "amount": 100000,
            "currency": "VND",
            "connector": "ibis",
            "card_network": "Visa",
            "payment_method_type": "credit",
            "capture_method": "automatic",
            "merchant_connector_id": "mca_ibis_01",
        }
        return self.put("payment_attempt", at, **{**base, **values})


@pytest.fixture
def env(tmp_path: Path) -> Iterator[tuple[LakeFixture, object, Path, Path, Cdc]]:
    lake = LakeFixture(new_run_id())
    lake.create_namespaces()
    catalog = rest_catalog(settings=SETTINGS)
    ensure_tables(catalog, lake.raw_namespace)
    cdc = Cdc(lake)
    target = tmp_path / "dbt_target"
    _dbt(lake, target, "run", "--select", *(f"stg_{t}" for t in CDC_TABLES))
    try:
        yield lake, catalog, tmp_path / "landing", target, cdc
    finally:
        lake.drop_namespaces()


T0 = datetime(2026, 4, 1, 3, 0, tzinfo=UTC)  # 2026-04-01 10:00 VN


def _money_events(lake: LakeFixture) -> dict[tuple[str, str], tuple]:
    rows = trino.query(
        f"SELECT event_type, external_ref, parent_ref, amount_minor, event_at_utc, due_date, "
        f"expected_fee_minor FROM {qualified('core', 'money_event', lake.prefix)}",
        SETTINGS.trino_url,
    )
    return {(r[0], r[1]): r[2:] for r in rows}


def _seed_ledger_cases(cdc: Cdc) -> None:
    """One case per row of spec §3.1, plus what must not produce events."""
    # automatic attempt: authorized then charged twice (only the first charged version counts)
    cdc.attempt("a_auto", T0, status="authorized", connector_transaction_id="tx_auto")
    cdc.attempt(
        "a_auto", T0 + timedelta(minutes=5), status="charged", connector_transaction_id="tx_auto"
    )
    cdc.attempt(
        "a_auto", T0 + timedelta(hours=2), status="charged", connector_transaction_id="tx_auto"
    )
    # manual_multiple: two charged captures, attempt charged afterwards gives no attempt event
    mm = {"capture_method": "manual_multiple", "connector_transaction_id": "tx_mm"}
    cdc.attempt("a_mm", T0, status="authorized", **mm)
    for i, amount in ((1, 30000), (2, 70000)):
        cap = {
            "capture_id": f"cap_{i}",
            "payment_id": "pay_a_mm",
            "merchant_id": "m_1",
            "authorized_attempt_id": "a_mm",
            "amount": amount,
            "currency": "VND",
            "connector": "ibis",
            "capture_sequence": i,
        }
        cdc.put("captures", T0 + timedelta(minutes=i), status="started", **cap)
        cdc.put(
            "captures",
            T0 + timedelta(minutes=10 + i),
            status="charged",
            connector_capture_id=f"ccap_{i}",
            **cap,
        )
    cdc.attempt("a_mm", T0 + timedelta(minutes=20), status="charged", **mm)
    # refunds of a_auto: one fails, then two partial refunds succeed (separate keys)
    for rid, status, amount, minutes in (
        ("r_fail", "failure", 40000, 30),
        ("r_1", "success", 40000, 40),
        ("r_2", "success", 10000, 50),
    ):
        cdc.put(
            "refund",
            T0 + timedelta(days=2, minutes=minutes),
            refund_id=rid,
            payment_id="pay_a_auto",
            merchant_id="m_1",
            attempt_id="a_auto",
            connector_transaction_id="tx_auto",
            connector="ibis",
            connector_refund_id=f"c{rid}",
            refund_amount=amount,
            total_amount=100000,
            currency="VND",
            refund_status=status,
        )
    # sandbox account and a connector without tariff: no events
    cdc.put(
        "merchant_connector_account",
        T0,
        merchant_connector_id="mca_sandbox_ibis_01",
        test_mode=True,
    )
    cdc.attempt(
        "a_sbx",
        T0,
        status="charged",
        connector_transaction_id="tx_sbx",
        merchant_connector_id="mca_sandbox_ibis_01",
    )
    cdc.attempt(
        "a_kes", T0, status="charged", connector_transaction_id="tx_kes", connector="kestrel"
    )


def _dispute(cdc: Cdc, at: datetime, stage: str, status: str) -> int:
    return cdc.put(
        "dispute",
        at,
        dispute_id="d_1",
        payment_id="pay_a_auto",
        attempt_id="a_auto",
        merchant_id="m_1",
        connector="ibis",
        connector_dispute_id="cd_1",
        connector_reason_code="IB_FRAUD_01",
        dispute_amount=50000,
        amount="50000",
        currency="VND",
        dispute_stage=stage,
        dispute_status=status,
    )


def test_money_event_ledger_rules_and_multi_run_dispute(env) -> None:
    lake, catalog, root, target, cdc = env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, tzinfo=UTC))
    _seed_ledger_cases(cdc)
    d_open = T0 + timedelta(days=20)
    _dispute(cdc, d_open, "pre_dispute", "dispute_opened")
    _dispute(cdc, d_open + timedelta(days=5), "dispute", "dispute_opened")
    prev = _run_recon_build(lake, target, as_of="2026-04-30", build=True)

    ev = _money_events(lake)
    assert set(ev) == {
        ("settled", "tx_auto"),
        ("settled", "ccap_1"),
        ("settled", "ccap_2"),
        ("refund", "cr_1"),
        ("refund", "cr_2"),
        ("chargeback", "cd_1"),
        ("chargeback_fee", "cd_1"),
    }
    assert ev[("settled", "tx_auto")][:3] == (
        "tx_auto",
        100000,
        (T0 + timedelta(minutes=5)).replace(tzinfo=None),
    )
    assert ev[("settled", "ccap_2")][:2] == ("tx_mm", 70000)
    assert ev[("refund", "cr_1")][:2] == ("tx_auto", -40000)
    assert ev[("chargeback", "cd_1")][:2] == ("tx_auto", -50000)
    assert ev[("chargeback_fee", "cd_1")][1] == 0
    # 2026-04-01 (Wed) + 3 business days; dispute money moves next business day.
    assert ev[("settled", "tx_auto")][3] == date(2026, 4, 6)
    chargeback_at = ev[("chargeback", "cd_1")][2]

    # Run 2: the dispute gets more versions and is won; no new payment_attempt row at all.
    _dispute(cdc, d_open + timedelta(days=9), "dispute", "dispute_challenged")
    _dispute(cdc, d_open + timedelta(days=30), "dispute", "dispute_won")
    _run_recon_build(lake, target, as_of="2026-05-31", prev_state=prev, build=True)
    ev = _money_events(lake)
    assert ev[("chargeback", "cd_1")][2] == chargeback_at  # first version kept across runs
    assert ev[("chargeback_reversal", "cd_1")][:2] == ("tx_auto", 50000)
    internal = trino.query(
        f"SELECT event_type, status FROM {qualified('core', 'recon_internal', lake.prefix)} "
        "WHERE external_ref = 'cd_1'",
        SETTINGS.trino_url,
    )
    assert {r[0] for r in internal} == {"chargeback", "chargeback_fee", "chargeback_reversal"}

    _assert_recon_matches_full_refresh(lake, target, as_of="2026-05-31")


def test_late_refund_enters_affected_keys_without_attempt_change(env) -> None:
    lake, catalog, root, target, cdc = env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, tzinfo=UTC))
    cdc.attempt("a_1", T0, status="charged", connector_transaction_id="tx_1")
    prev = _run_recon_build(lake, target, as_of="2026-04-02")
    cdc.put(
        "refund",
        T0 + timedelta(days=1),
        refund_id="r_late",
        payment_id="pay_a_1",
        merchant_id="m_1",
        attempt_id="a_1",
        connector_transaction_id="tx_1",
        connector="ibis",
        connector_refund_id="cr_late",
        refund_amount=5000,
        currency="VND",
        refund_status="success",
    )
    _run_recon_build(lake, target, as_of="2026-04-03", prev_state=prev)
    rows = trino.query(
        f"SELECT event_type, external_ref, status FROM {qualified('core', 'recon_internal', lake.prefix)} "
        "ORDER BY event_type",
        SETTINGS.trino_url,
    )
    assert rows == [("refund", "cr_late", "pending"), ("settled", "tx_1", "pending")]
    hist = trino.query(
        f"SELECT subject_key FROM {qualified('core', 'recon_status_history', lake.prefix)} "
        "WHERE subject = 'money_event'",
        SETTINGS.trino_url,
    )
    assert ("ibis|refund|cr_late",) in hist


def test_file_side_keys_duplicates_and_payout(env) -> None:
    lake, catalog, root, target, cdc = env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, tzinfo=UTC))
    _seed_ledger_cases(cdc)
    _dispute(cdc, T0 + timedelta(days=1), "dispute", "dispute_opened")
    lines = [
        _sb_line("tx_auto", gross="100000", fee="3250"),
        _sb_line("tx_auto", gross="100000", fee="3250"),  # a true duplicate line
        _sb_line(
            "cr_1", event_code="I0002", direction="DR", gross="40000", fee="0", parent_ref="tx_auto"
        ),
        _sb_line(
            "cr_2", event_code="I0002", direction="DR", gross="10000", fee="0", parent_ref="tx_auto"
        ),
        _sb_line(
            "cd_1", event_code="I0003", direction="DR", gross="50000", fee="0", parent_ref="tx_auto"
        ),
        _sb_line(
            "cd_1", event_code="I0004", direction="DR", gross="0", fee="0", parent_ref="tx_auto"
        ),
        _sb_line("", event_code="I0400", direction="DR", gross="96500", fee="0"),
    ]
    _ingest_stl(
        catalog,
        lake.raw_namespace,
        root,
        "b1",
        batch_id="20260406",
        part=1,
        sb_raw_lines=lines,
        sf=(200000, 96500 + 100000, 6500),
        delivered_at=datetime(2026, 4, 5, 23, 0, tzinfo=UTC),
    )
    _run_recon_build(lake, target, as_of="2026-04-06")
    file_rows = trino.query(
        f"SELECT line_no, event_type, external_ref, status "
        f"FROM {qualified('core', 'recon_file_line', lake.prefix)} ORDER BY line_no",
        SETTINGS.trino_url,
    )
    statuses = [(r[1], r[2], r[3]) for r in file_rows]
    assert statuses == [
        ("settled", "tx_auto", "matched"),
        ("settled", "tx_auto", "duplicate"),
        ("refund", "cr_1", "matched"),
        ("refund", "cr_2", "matched"),
        ("chargeback", "cd_1", "matched"),
        ("chargeback_fee", "cd_1", "matched"),
        ("payout", None, "not_applicable"),
    ]
    internal = dict(
        trino.query(
            f"SELECT event_type || '|' || external_ref, status "
            f"FROM {qualified('core', 'recon_internal', lake.prefix)}",
            SETTINGS.trino_url,
        )
    )
    assert internal["refund|cr_1"] == internal["refund|cr_2"] == "matched"
    assert internal["chargeback|cd_1"] == "matched"
    assert (
        internal["chargeback_fee|cd_1"] == "matched"
    )  # chargeback_fee_minor = 0 in the seed tariff

    # Two runs in a row: the second merges nothing (AGENTS.md rule 7).
    before = trino.query(
        f"SELECT * FROM {qualified('core', 'recon_file_line', lake.prefix)} ORDER BY line_no",
        SETTINGS.trino_url,
    )
    _run_recon_build(lake, target, as_of="2026-04-06")
    after = trino.query(
        f"SELECT * FROM {qualified('core', 'recon_file_line', lake.prefix)} ORDER BY line_no",
        SETTINGS.trino_url,
    )
    assert after == before


def test_warn_tests_unit_x100_and_manual_multiple_without_captures(env) -> None:
    lake, catalog, root, target, cdc = env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, tzinfo=UTC))
    cdc.attempt(
        "a_bad",
        T0,
        status="charged",
        connector_transaction_id="tx_bad",
        capture_method="manual_multiple",
    )
    for day, gross in ((6, "100000"), (7, "10000000")):  # file of the 7th: VND x 100
        _ingest_stl(
            catalog,
            lake.raw_namespace,
            root,
            f"b{day}",
            batch_id=f"202604{day:02d}",
            part=1,
            sb_raw_lines=[_sb_line(f"tx_{day}", gross=gross, fee="0")],
            sf=(int(gross), 0, 0),
            delivered_at=datetime(2026, 4, day - 1, 23, 0, tzinfo=UTC),
        )
    out = _dbt(lake, target, "build", "--select", "tag:recon", variables={"as_of": "2026-04-07"})
    assert "WARN" in out
    assert "gross_median_within_ratio_settlement_line" in out
    assert "manual_multiple_charged_has_captures_money_event" in out
    clean_out = _dbt(
        lake,
        target,
        "build",
        "--select",
        "stg_ibis_settlement_line",
        "settlement_line",
        variables={"as_of": "2026-04-06"},
    )
    assert "WARN 1 gross_median_within_ratio" not in clean_out


def test_due_date_contract_tz_new_merchant_and_early_morning(env) -> None:
    lake, catalog, root, target, cdc = env
    _seed_refs(catalog, lake.raw_namespace, root, datetime(2026, 1, 1, tzinfo=UTC))
    profile = _write_file(
        root / "reference" / "merchant_profile" / "merchant_profile_20260101.csv",
        b"merchant_id,display_name,mcc,segment,onboarded_on,is_test,effective_from,effective_to,data_origin\n"
        b"m_new,New,5411,small,2026-03-20,false,2026-03-20,,simulated\n"
        b"m_1,Old,5411,large,2025-01-01,false,2025-01-01,,simulated\n",
        datetime(2026, 1, 1, tzinfo=UTC),
    )
    ingest_file(catalog, lake.raw_namespace, root, profile, datetime(2026, 1, 1, 0, 1, tzinfo=UTC))
    _dbt(lake, target, "run", "--select", "merchant_profile")
    # 2026-04-01 23:30 UTC = 2026-04-02 06:30 VN: the VN date, not the UTC date.
    early = datetime(2026, 4, 1, 23, 30, tzinfo=UTC)
    cdc.attempt("a_old", early, status="charged", connector_transaction_id="tx_old")
    cdc.attempt(
        "a_new", early, status="charged", connector_transaction_id="tx_new", merchant_id="m_new"
    )
    _run_recon_build(lake, target, as_of="2026-04-02")
    rows = dict(
        (r[0], r[1:])
        for r in trino.query(
            f"SELECT external_ref, event_date_vn, event_date_contract, due_date "
            f"FROM {qualified('core', 'money_event', lake.prefix)}",
            SETTINGS.trino_url,
        )
    )
    assert rows["tx_old"] == (date(2026, 4, 2), date(2026, 4, 2), date(2026, 4, 7))  # +3 bdays
    assert rows["tx_new"][2] == date(2026, 4, 13)  # within 90 days of onboarding: +7 bdays


def _kestrel_cost_csv() -> bytes:
    """Default tariff plus a Kestrel Visa credit VND pair: wildcard region (domestic price) and INTERNATIONAL."""
    rows = [
        "kestrel,Visa,,credit,IC_PLUS_PLUS,1.9700,1.5500,0.1200,0.3000,500,0,250000,VND,1,7,"
        "Asia/Ho_Chi_Minh,2025-10-01,,simulated",
        "kestrel,Visa,INTERNATIONAL,credit,IC_PLUS_PLUS,2.8200,1.5500,0.9700,0.3000,500,0,250000,VND,1,7,"
        "Asia/Ho_Chi_Minh,2025-10-01,,simulated",
    ]
    return _default_connector_cost_csv() + ("\n".join(rows) + "\n").encode("utf-8")


def test_region_type_from_issuer_country_picks_the_tariff_row(env) -> None:
    """Spec Lát B §3.2: VN is DOMESTIC, any other code INTERNATIONAL, NULL keeps the wildcard row.

    a_late has no code on its first version and gets it from a later snapshot (`op=r`) version,
    the backfill shape of the incremental snapshot: region_type fills in, event_at_utc stays.
    """
    lake, catalog, root, target, cdc = env
    _seed_refs(
        catalog,
        lake.raw_namespace,
        root,
        datetime(2026, 1, 1, tzinfo=UTC),
        cost_csv=_kestrel_cost_csv(),
    )
    kes = {"connector": "kestrel", "status": "charged", "merchant_connector_id": "mca_kes_01"}
    cdc.attempt("a_dom", T0, connector_transaction_id="tx_dom", payment_method_data="VN", **kes)
    cdc.attempt("a_intl", T0, connector_transaction_id="tx_intl", payment_method_data="US", **kes)
    cdc.attempt("a_none", T0, connector_transaction_id="tx_none", **kes)
    cdc.attempt("a_late", T0, connector_transaction_id="tx_late", **kes)
    _run_recon_build(lake, target, as_of="2026-04-02")

    sql = (
        "SELECT external_ref, region_type, expected_fee_minor, event_at_utc "
        f"FROM {qualified('core', 'money_event', lake.prefix)}"
    )
    first = {r[0]: tuple(r[1:]) for r in trino.query(sql, SETTINGS.trino_url)}
    # 100,000 VND: 1.97% + 500 = 2,470 (wildcard row); 2.82% + 500 = 3,320 (INTERNATIONAL row).
    assert first["tx_dom"][:2] == ("DOMESTIC", 2470)
    assert first["tx_intl"][:2] == ("INTERNATIONAL", 3320)
    assert first["tx_none"][:2] == (None, 2470)
    assert first["tx_late"][:2] == (None, 2470)

    cdc.attempt(
        "a_late",
        T0 + timedelta(days=1),
        connector_transaction_id="tx_late",
        payment_method_data="SG",
        **kes,
    )
    _run_recon_build(lake, target, as_of="2026-04-03")
    second = {r[0]: tuple(r[1:]) for r in trino.query(sql, SETTINGS.trino_url)}
    assert second["tx_late"] == ("INTERNATIONAL", 3320, first["tx_late"][2])
    assert {k: v for k, v in second.items() if k != "tx_late"} == {
        k: v for k, v in first.items() if k != "tx_late"
    }
    _assert_recon_matches_full_refresh(lake, target, as_of="2026-04-03")

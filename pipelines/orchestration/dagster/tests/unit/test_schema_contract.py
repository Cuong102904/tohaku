"""Schema contract between the source (raw), the type maps and events: pure comparison logic
plus ``contract_findings`` / ``assert_contract`` with a scripted Trino and registry."""

from pathlib import Path

import httpx
import pytest

from tohaku_lake import schema_contract as sc
from tohaku_lake.resources import LakeResource

DBT = Path(__file__).resolve().parents[4] / "transform" / "dbt"


def _entry(name, raw_type="string", target="varchar", cast=None):
    return {"name": name, "raw_type": raw_type, "target_type": target, "cast": cast, "toast": None}


TYPE_MAP = [
    _entry("id"),
    _entry("n", "int", "integer"),
    _entry("amount", "long", "bigint"),
    _entry("created", "io.debezium.time.MicroTimestamp", "timestamp(6)", "x"),
]
RAW_AFTER = {"id": "varchar", "n": "integer", "amount": "bigint", "created": "bigint"}
FIELDS = {"id", "n", "amount", "created"}
EVENTS = {"id": "varchar", "n": "integer", "amount": "bigint", "created": "timestamp(6)"}


def _compare(**overrides):
    arguments = {
        "type_map": TYPE_MAP,
        "ignored": [],
        "raw_after": RAW_AFTER,
        "latest_fields": FIELDS,
        "events_columns": EVENTS,
    } | overrides
    return sc.compare(**arguments)


def test_parse_row_type_nested_and_quoted():
    parsed = sc.parse_row_type('row(a varchar, "b c" decimal(38,2), d row(x int))')
    assert parsed == {"a": "varchar", "b c": "decimal(38,2)", "d": "row(x int)"}


def test_expected_raw_type_temporal_and_decimal():
    assert sc.expected_raw_type(_entry("a")) == "varchar"
    assert sc.expected_raw_type(_entry("a", "long", "bigint")) == "bigint"
    assert sc.expected_raw_type(_entry("a", "int", "integer")) == "integer"
    assert sc.expected_raw_type(_entry("a", "boolean", "boolean")) == "boolean"
    assert sc.expected_raw_type(_entry("a", "float", "real")) == "real"
    assert sc.expected_raw_type(_entry("a", "double", "double")) == "double"
    assert sc.expected_raw_type(_entry("a", "bytes", "varbinary")) == "varbinary"
    for logical, raw in (
        ("io.debezium.time.MicroTimestamp", "bigint"),
        ("io.debezium.time.Timestamp", "bigint"),
        ("io.debezium.time.ZonedTimestamp", "varchar"),
        ("io.debezium.time.Date", "integer"),
        ("io.debezium.time.MicroTime", "bigint"),
    ):
        assert sc.expected_raw_type(_entry("a", logical, "x")) == raw
    decimal = _entry("a", "org.apache.kafka.connect.data.Decimal", "decimal(38,4)")
    assert sc.expected_raw_type(decimal) == "decimal(38,4)"


def test_compare_clean():
    assert _compare() == []


def test_compare_removed_at_source():
    (finding,) = _compare(latest_fields=FIELDS - {"amount"})
    assert (finding.severity, finding.column) == ("ERROR", "amount")
    assert "removed at source" in finding.message


def test_compare_retyped():
    (finding,) = _compare(raw_after=RAW_AFTER | {"n": "bigint"})
    assert (finding.severity, finding.column) == ("ERROR", "n")
    assert "retyped" in finding.message


def test_compare_new_column_warn():
    (finding,) = _compare(raw_after=RAW_AFTER | {"extra": "varchar"})
    assert (finding.severity, finding.column) == ("WARN", "extra")
    assert "new column" in finding.message


def test_compare_ignored_column_silent():
    assert _compare(raw_after=RAW_AFTER | {"extra": "varchar"}, ignored=["extra"]) == []


def test_compare_events_type_mismatch():
    (finding,) = _compare(events_columns=EVENTS | {"amount": "varchar"})
    assert (finding.severity, finding.column) == ("ERROR", "amount")
    assert "events" in finding.message


def test_compare_events_absent_is_not_checked():
    assert _compare(events_columns=None) == []


def test_load_contract_reads_committed_type_map():
    type_map, ignored = sc.load_contract(DBT, "payment_intent")
    assert type_map[0]["name"] == "payment_id"
    assert ignored == []


class _Scripted:
    """Trino answers for contract_findings: raw/events column lists by table."""

    def __init__(self, raw=None, events=None, before="row(payment_id varchar)"):
        self.raw, self.events, self.before = raw, events, before

    def query(self, sql, url=None):
        if "information_schema.tables" in sql:
            return [(t,) for t in self.tables(sql)]
        if sql.startswith("SHOW COLUMNS FROM"):
            return self.show_columns(sql)
        raise AssertionError(sql)

    def tables(self, sql):
        layer = "raw" if "'raw'" in sql else "events"
        columns = self.raw if layer == "raw" else self.events
        if columns is None:
            return []
        return [t for t in ("payment_intent", "payment_attempt") if f"table_name = '{t}'" in sql]

    def show_columns(self, sql):
        if ".raw." in sql:
            after = "row(" + ", ".join(f"{k} {v}" for k, v in self.raw.items()) + ")"
            return [("before", self.before, "", ""), ("after", after, "", "")]
        return [(k, v, "", "") for k, v in self.events.items()]


def _lake():
    return LakeResource(
        trino_url="http://x:1", kafka_bootstrap="k:1", topic_prefix="tp", sink_connector="s"
    )


def _patch(monkeypatch, scripted, fields):
    monkeypatch.setattr(sc.trino, "query", scripted.query)
    monkeypatch.setattr(sc.registry, "fetch_schema", lambda subject, url=None: fields(subject))


def _intent_map():
    type_map, _ = sc.load_contract(DBT, "payment_intent")
    return type_map


def _raw_for(type_map, **retype):
    return {c["name"]: retype.get(c["name"], sc.expected_raw_type(c)) for c in type_map}


def test_contract_findings_missing_raw_is_empty(monkeypatch):
    _patch(monkeypatch, _Scripted(raw=None), lambda s: pytest.fail("registry must not be read"))
    assert sc.contract_findings(_lake(), DBT) == {t: [] for t in sc.SOURCE_TABLES}


def test_before_lags_after_is_never_a_finding(monkeypatch):
    """A column the sink has not yet added to ``before`` is normal right after a schema change."""
    type_map = _intent_map()
    scripted = _Scripted(raw=_raw_for(type_map), events=None, before="row(payment_id varchar)")
    names = {c["name"] for c in type_map}
    _patch(monkeypatch, scripted, lambda s: {"fields": [{"name": n} for n in names]})
    assert sc.contract_findings(_lake(), DBT)["payment_intent"] == []


def test_contract_findings_reads_latest_value_subject(monkeypatch):
    type_map = _intent_map()
    scripted = _Scripted(raw=_raw_for(type_map), events=None)
    subjects = []

    def fields(subject):
        subjects.append(subject)
        return {"fields": [{"name": c["name"]} for c in type_map]}

    _patch(monkeypatch, scripted, fields)
    sc.contract_findings(_lake(), DBT)
    assert "tp.public.payment_intent.Value" in subjects


def test_assert_contract_raises_on_error(monkeypatch):
    finding = sc.Finding("ERROR", "amount", "removed at source")
    warn = sc.Finding("WARN", "extra", "new column")
    monkeypatch.setattr(
        sc, "contract_findings", lambda lake, project: {"payment_intent": [finding, warn]}
    )
    with pytest.raises(sc.SchemaContractError, match=r"payment_intent\.amount.*removed at source"):
        sc.assert_contract(_lake(), DBT)


def test_assert_contract_passes_on_warn_only(monkeypatch):
    warn = sc.Finding("WARN", "extra", "new column")
    monkeypatch.setattr(sc, "contract_findings", lambda lake, project: {"payment_intent": [warn]})
    sc.assert_contract(_lake(), DBT)


def _registry_down(subject):
    raise httpx.ConnectError("connection refused")


def test_registry_outage_is_a_warning_not_a_block(monkeypatch):
    """The load reads raw only: a registry outage must not stop it (only a WARN)."""
    type_map = _intent_map()
    _patch(monkeypatch, _Scripted(raw=_raw_for(type_map), events=None), _registry_down)
    findings = sc.contract_findings(_lake(), DBT)["payment_intent"]
    assert [f.severity for f in findings] == ["WARN"]
    assert "registry unreachable" in findings[0].message
    sc.assert_contract(_lake(), DBT)  # does not raise


def test_registry_outage_keeps_the_lake_side_rules(monkeypatch):
    type_map = _intent_map()
    retyped = _raw_for(type_map, **{type_map[0]["name"]: "double"})
    _patch(monkeypatch, _Scripted(raw=retyped, events=None), _registry_down)
    with pytest.raises(sc.SchemaContractError, match="retyped in raw"):
        sc.assert_contract(_lake(), DBT)

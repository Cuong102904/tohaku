"""Render cdc_dedup with plain Jinja: the SQL shape of the technical dedup in core.stg_<table>."""

from pathlib import Path
from types import SimpleNamespace

import jinja2

DBT = Path(__file__).resolve().parents[4] / "transform" / "dbt"


COLUMNS = ["attempt_id", "merchant_id", "status", "source_lsn", "kafka_ts", "kafka_offset"]


def _render(events_relation: str, pk_columns: list[str]) -> str:
    environment = jinja2.Environment(extensions=["jinja2.ext.do"])
    source = (DBT / "macros" / "cdc_dedup.sql").read_text()
    template = environment.from_string(
        source + "{{ cdc_dedup(events, pks) }}",
        globals={
            "events": events_relation,
            "pks": pk_columns,
            "execute": True,
            "adapter": SimpleNamespace(
                get_columns_in_relation=lambda relation: [SimpleNamespace(name=c) for c in COLUMNS]
            ),
        },
    )
    return template.render()


def test_dedup_partitions_by_both_pk_columns_and_lsn():
    sql = _render("iceberg.events.payment_attempt", ["attempt_id", "merchant_id"])
    assert "PARTITION BY attempt_id, merchant_id, source_lsn" in sql
    assert "FROM iceberg.events.payment_attempt" in sql
    assert "= 1" in sql


def test_dedup_orders_by_kafka_ts_then_offset():
    sql = _render("iceberg.events.payment_intent", ["payment_id", "merchant_id"])
    assert "ORDER BY kafka_ts, kafka_offset" in sql


def test_dedup_selects_every_events_column_and_not_the_rank():
    sql = _render("iceberg.events.payment_attempt", ["attempt_id", "merchant_id"])
    outer = sql.rsplit("FROM (", 1)[0]
    for column in COLUMNS:
        assert f'"{column}"' in outer
    assert "dedup_rank" not in outer

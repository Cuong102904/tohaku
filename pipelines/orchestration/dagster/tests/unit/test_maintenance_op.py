"""The maintenance op without a stack: Trino is replaced by a recorder (spec 2026-11-12 sections
4.2 and 4.3)."""

from datetime import UTC, datetime

import pytest
from dagster import build_op_context

from tohaku_lake import maintenance
from tohaku_lake.assets_dbt import lake_dbt_job
from tohaku_lake.maintenance import MaintenanceConfig, MaintenanceFailed, maintenance_tables
from tohaku_lake.resources import LakeResource

LAKE = LakeResource(
    trino_url="http://trino.test:8080",
    kafka_bootstrap="kafka.test:9092",
    topic_prefix="tohaku.oltp",
    sink_connector="tohaku-iceberg-cdc",
)


class FakeTrino:
    """Records every statement; raises for the statements a test marks as failing."""

    def __init__(self, fail_on: tuple[str, ...] = ()):
        self.fail_on = fail_on
        self.statements: list[str] = []
        self.max_run_times: list[str] = []

    def _run(self, sql: str, max_run_time: str):
        self.statements.append(sql)
        self.max_run_times.append(max_run_time)
        if any(marker in sql for marker in self.fail_on):
            raise RuntimeError(f"boom: {sql}")
        if "information_schema.tables" in sql:
            return [("payment_intent",), ("payment_attempt",)]
        if "max(raw_committed_at)" in sql:
            return [(datetime(2026, 11, 12, tzinfo=UTC),)]
        return [(0,)]

    def query(self, sql, trino_url=None, max_run_time="30m"):
        return self._run(sql, max_run_time)

    def execute_all(self, statements, trino_url=None, max_run_time="30m"):
        return [self._run(sql, max_run_time) for sql in statements]


def _run(monkeypatch, fake: FakeTrino):
    monkeypatch.setattr(maintenance.trino, "query", fake.query)
    monkeypatch.setattr(maintenance.trino, "execute_all", fake.execute_all)
    context = build_op_context()
    return list(maintenance_tables(context, MaintenanceConfig(before_day="2026-11-12"), LAKE))


def _touched(fake: FakeTrino, table: str, statement: str) -> bool:
    return any(table in sql and statement in sql for sql in fake.statements)


def test_one_table_failure_does_not_stop_others(monkeypatch):
    fake = FakeTrino(fail_on=('raw."payment_intent" EXECUTE optimize',))
    with pytest.raises(MaintenanceFailed, match=r"raw\.payment_intent: optimize"):
        _run(monkeypatch, fake)
    assert _touched(fake, 'raw."payment_attempt"', "expire_snapshots")
    assert _touched(fake, 'events."payment_intent"', "optimize")
    assert _touched(fake, 'events."payment_attempt"', "remove_orphan_files")


def test_watermark_read_failure_skips_expire_of_that_table(monkeypatch):
    fake = FakeTrino(fail_on=('max(raw_committed_at) FROM iceberg.events."payment_attempt"',))
    with pytest.raises(MaintenanceFailed, match=r"raw\.payment_attempt: watermark"):
        _run(monkeypatch, fake)
    assert not _touched(fake, 'raw."payment_attempt"', "expire_snapshots")
    assert _touched(fake, 'raw."payment_intent"', "expire_snapshots")


def test_maintenance_uses_long_max_run_time(monkeypatch):
    fake = FakeTrino()
    _run(monkeypatch, fake)
    assert fake.max_run_times and set(fake.max_run_times) == {"2h"}


def test_job_tags():
    assert maintenance.maintenance.tags == {
        "dagster/max_runtime": "10800",
        "dagster/max_retries": "2",
        "dagster/retry_strategy": "FROM_FAILURE",
    }
    assert lake_dbt_job.tags == {
        "tohaku/dbt-lake": "1",
        "dagster/max_runtime": "1800",
        "dagster/max_retries": "3",
        "dagster/retry_strategy": "FROM_FAILURE",
    }

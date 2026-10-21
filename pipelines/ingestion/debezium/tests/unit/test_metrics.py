import json
import re
from pathlib import Path

import httpx
import pytest
import yaml
from prometheus_client.parser import text_string_to_metric_families

from tohaku_cdc.connect_api import ConnectClient
from tohaku_cdc.metrics import (
    collect_status,
    load_status_settings,
    render_pg_queries,
    render_status_metrics,
)
from tohaku_cdc.settings import CdcError, ConnectorStatus, StatusSettings

REPO = Path(__file__).resolve().parents[5]
SETTINGS = StatusSettings("http://connect:8083", "tohaku-payments-cdc")


def samples(text):
    return {
        (s.name, tuple(sorted(s.labels.items()))): s.value
        for f in text_string_to_metric_families(text)
        for s in f.samples
    }


def status(connector="RUNNING", tasks=("RUNNING",)):
    return ConnectorStatus(connector, tasks, None, None, None, None, None)


def test_failed_scrape_does_not_publish_old_green_state():
    output = render_status_metrics(None, scrape_ok=False)
    assert "tohaku_connect_status_scrape_success 0" in output
    assert 'state="RUNNING"' not in output


def test_running_to_failed_moves_the_single_active_state():
    running = samples(render_status_metrics(status(), scrape_ok=True))
    failed = samples(render_status_metrics(status(tasks=("FAILED",)), scrape_ok=True))

    def key(state):
        return (
            "tohaku_connect_state",
            (("connector", "tohaku-payments-cdc"), ("state", state), ("task", "0")),
        )

    assert running[key("RUNNING")] == 1 and running[key("FAILED")] == 0
    assert failed[key("RUNNING")] == 0 and failed[key("FAILED")] == 1
    assert failed[("tohaku_connect_status_scrape_success", ())] == 1


def test_unknown_state_is_not_reported_as_running():
    output = samples(render_status_metrics(status(connector="WEIRD"), scrape_ok=True))
    connector = {
        labels: v for (name, labels), v in output.items() if ("task", "connector") in labels
    }
    assert (
        connector[
            (("connector", "tohaku-payments-cdc"), ("state", "UNKNOWN"), ("task", "connector"))
        ]
        == 1
    )
    assert sum(connector.values()) == 1


def test_empty_task_list_exports_connector_only():
    output = render_status_metrics(status(tasks=()), scrape_ok=True)
    assert 'task="0"' not in output and 'task="connector"' in output


def test_connector_label_is_validated():
    with pytest.raises(CdcError):
        render_status_metrics(status(), scrape_ok=True, connector_name='x"} 1\nevil{')


def client_for(handler):
    return ConnectClient(
        "http://connect:8083",
        httpx.Client(transport=httpx.MockTransport(handler)),
        async_transport=httpx.MockTransport(handler),
    )


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(404, json={"error_code": 404, "message": "postgres://user:SECRET@db"}),
        httpx.Response(200, json={"connector": {"state": 1}, "tasks": "x"}),
        httpx.Response(200, content=b"not json SECRET"),
    ],
)
def test_rest_errors_publish_scrape_failure_without_raw_error(response):
    output = collect_status(SETTINGS, client_for(lambda request: response))
    assert "tohaku_connect_status_scrape_success 0" in output
    assert "tohaku_connect_state" not in output and "SECRET" not in output


def test_rest_timeout_publishes_scrape_failure():
    def handler(request):
        raise httpx.ReadTimeout("timed out reading postgres://SECRET")

    output = collect_status(SETTINGS, client_for(handler))
    assert "tohaku_connect_status_scrape_success 0" in output and "SECRET" not in output


def test_collect_status_reads_fresh_rest_state():
    body = {"connector": {"state": "RUNNING"}, "tasks": [{"id": 0, "state": "FAILED"}]}
    output = samples(
        collect_status(SETTINGS, client_for(lambda request: httpx.Response(200, json=body)))
    )
    assert (
        output[
            (
                "tohaku_connect_state",
                (("connector", "tohaku-payments-cdc"), ("state", "FAILED"), ("task", "0")),
            )
        ]
        == 1
    )


def test_status_settings_need_no_source_credentials():
    settings = load_status_settings({"TOHAKU_CONNECT_URL": "http://connect:8083"})
    assert settings == StatusSettings("http://connect:8083", "tohaku-payments-cdc")


def test_pg_queries_reject_unsafe_slot_names():
    for name in ("x'; DROP TABLE t; --", "Upper", "", "a b"):
        with pytest.raises(CdcError):
            render_pg_queries(name)


def test_pg_queries_return_a_row_without_slot_and_filter_by_database():
    config = yaml.safe_load(render_pg_queries("tohaku_payments_cdc"))
    query = config["tohaku_pg_slot"]["query"]
    assert "LEFT JOIN pg_replication_slots" in query and "FROM (SELECT 1) AS anchor" in query
    assert (
        "s.slot_name = 'tohaku_payments_cdc'" in query
        and "s.database = current_database()" in query
    )
    columns = {name for metric in config["tohaku_pg_slot"]["metrics"] for name in metric}
    assert {
        "present",
        "active",
        "lsn_available",
        "retained_bytes",
        "confirmed_lag_bytes",
        "lost",
        "wal_budget_bytes",
    } <= columns


def test_committed_pg_queries_match_renderer():
    committed = (REPO / "infra/monitoring/prometheus/postgres-queries.yml").read_text()
    assert committed == render_pg_queries("tohaku_payments_cdc")


def exported_metric_names():
    names = set()
    for path in ("infra/services/kafka-connect/jmx.yml", "infra/services/kafka/jmx.yml"):
        names |= {rule["name"] for rule in yaml.safe_load((REPO / path).read_text())["rules"]}
    pg = yaml.safe_load(render_pg_queries("tohaku_payments_cdc"))["tohaku_pg_slot"]["metrics"]
    names |= {
        "tohaku_pg_slot_" + name
        for metric in pg
        for name, spec in metric.items()
        if spec["usage"] != "LABEL"
    }
    return names | {
        "tohaku_connect_state",
        "tohaku_connect_status_scrape_success",
        "tohaku_registry_up",
        "tohaku_registry_backup_lag_ids",
        "up",
        "pg_up",
        "pg_stat_database_numbackends",
    }


def test_metric_contract_is_exported():
    required = {
        "tohaku_cdc_snapshot_running",
        "tohaku_cdc_snapshot_completed",
        "tohaku_cdc_snapshot_aborted",
        "tohaku_cdc_snapshot_rows_scanned",
        "tohaku_cdc_snapshot_duration_seconds",
        "tohaku_cdc_stream_connected",
        "tohaku_cdc_source_lag_seconds",
        "tohaku_cdc_events_total",
        "tohaku_cdc_queue_capacity",
        "tohaku_cdc_queue_remaining",
        "tohaku_kafka_bytes_in_total",
        "tohaku_kafka_messages_in_total",
        "tohaku_kafka_partition_size_bytes",
        "tohaku_jvm_heap_used_bytes",
        "tohaku_jvm_heap_max_bytes",
        "tohaku_jvm_gc_collection_seconds_total",
        "tohaku_jvm_gc_collections_total",
    }
    assert required <= exported_metric_names()


def test_dashboard_uses_only_exported_metrics():
    dashboard = json.loads((REPO / "infra/monitoring/grafana/dashboards/cdc.json").read_text())
    assert dashboard["uid"] == "tohaku-cdc"
    exprs = [t["expr"] for p in dashboard["panels"] for t in p.get("targets", [])]
    assert exprs
    used = set()
    for expr in exprs:
        # Drop label lists, matchers and ranges; what remains outside calls are metric names.
        bare = re.sub(r"\b(by|on|without|ignoring)\s*\([^)]*\)", " ", expr)
        bare = re.sub(r"\{[^}]*\}|\[[^\]]*\]", " ", bare)
        used |= set(re.findall(r"\b[a-z_][a-z0-9_]*\b(?!\s*\()", bare)) - {"and", "or", "unless"}
    assert used and used <= exported_metric_names(), used - exported_metric_names()


def test_grafana_provisioning_is_read_only():
    datasource = yaml.safe_load(
        (REPO / "infra/monitoring/grafana/provisioning/datasources/prometheus.yml").read_text()
    )
    assert datasource["datasources"][0]["uid"] == "tohaku-prometheus"
    provider = yaml.safe_load(
        (REPO / "infra/monitoring/grafana/provisioning/dashboards/default.yml").read_text()
    )["providers"][0]
    assert provider["allowUiUpdates"] is False and provider["disableDeletion"] is True


def test_prometheus_scrapes_every_15s_and_never_holds_credentials():
    config = yaml.safe_load((REPO / "infra/monitoring/prometheus/prometheus.yml").read_text())
    assert (
        config["global"]["scrape_interval"] == "15s"
        and config["global"]["evaluation_interval"] == "15s"
    )
    jobs = {job["job_name"] for job in config["scrape_configs"]}
    assert {"connect", "kafka", "connect-status", "postgres"} <= jobs
    assert (
        "password" not in (REPO / "infra/monitoring/prometheus/prometheus.yml").read_text().lower()
    )


def test_alert_rules_use_only_exported_metrics():
    rules = yaml.safe_load((REPO / "infra/monitoring/prometheus/alerts.yml").read_text())["groups"][
        0
    ]["rules"]
    assert {r["alert"] for r in rules} == {
        "CdcTargetDown",
        "CdcTaskFailed",
        "CdcStatusUnavailable",
        "CdcSlotMissing",
        "CdcSlotWalLost",
        "CdcWalBudgetHigh",
        "CdcQueueHigh",
        "CdcSourceLagHigh",
        "CdcSourceUnreachable",
        "CdcSlotMetricsAbsent",
        "CdcRegistryUnavailable",
        "CdcConnectorStalledWhileRunning",
        "CdcRegistryBackupStale",
    }
    used = set()
    for rule in rules:
        bare = re.sub(r"\b(by|on|without|ignoring)\s*\([^)]*\)", " ", rule["expr"])
        bare = re.sub(r"\{[^}]*\}|\[[^\]]*\]", " ", bare)
        used |= set(re.findall(r"\b[a-z_][a-z0-9_]*\b(?!\s*\()", bare)) - {"and", "or", "unless"}
    assert used <= exported_metric_names(), used - exported_metric_names()
    assert all("receiver" not in str(rule) for rule in rules)


def test_registry_probe_reports_up_only_on_a_healthy_answer():
    from tohaku_cdc.metrics import probe_registry

    paths = []

    def record(request):
        paths.append(request.url.path)
        return httpx.Response(200, json={})

    ok = httpx.Client(transport=httpx.MockTransport(record))
    bad = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(503)))

    def hang(request):
        raise httpx.ReadTimeout("registry hangs http://registry:8080")

    hung = httpx.Client(transport=httpx.MockTransport(hang))
    assert probe_registry("http://registry:8080", ok) is True
    # A storage-backed endpoint: /system/info alone can answer while registry-db is down.
    assert paths == ["/apis/registry/v3/search/versions"]
    assert probe_registry("http://registry:8080", bad) is False
    assert probe_registry("http://registry:8080", hung) is False


def test_registry_metric_is_published_when_configured_even_if_connect_is_unreadable():
    body = {"connector": {"state": "RUNNING"}, "tasks": [{"id": 0, "state": "RUNNING"}]}
    up = collect_status(
        SETTINGS, client_for(lambda r: httpx.Response(200, json=body)), registry_up=True
    )
    assert "tohaku_registry_up 1" in up
    down = collect_status(SETTINGS, client_for(lambda r: httpx.Response(404)), registry_up=False)
    assert "tohaku_registry_up 0" in down and "tohaku_connect_status_scrape_success 0" in down
    assert "tohaku_registry_up" not in collect_status(
        SETTINGS, client_for(lambda r: httpx.Response(200, json=body))
    )


def test_status_settings_read_the_registry_url():
    settings = load_status_settings({"TOHAKU_REGISTRY_URL": "http://registry:8080"})
    assert settings.registry_url == "http://registry:8080"


def _registry_with_newest_id(newest):
    def handler(request):
        assert request.url.path == "/apis/registry/v3/search/versions"
        return httpx.Response(
            200, json={"count": 3, "versions": [{"globalId": newest}] if newest else []}
        )

    return httpx.Client(base_url="http://registry:8080", transport=httpx.MockTransport(handler))


def _meta(directory, name, max_id):
    (directory / f"{name}.sql.meta.json").write_text(json.dumps({"max_id": max_id, "versions": 1}))


def test_latest_backup_meta_picks_the_newest_backup_of_that_project_only(tmp_path):
    from tohaku_cdc.registry import latest_backup_meta

    _meta(tmp_path, "tohaku-cdc-20261001T000000Z", 10)
    _meta(tmp_path, "tohaku-cdc-20261003T000000Z", 30)
    _meta(tmp_path, "tohaku-cdc-test-x-20261009T000000Z", 99)  # another project sharing the prefix
    assert latest_backup_meta(tmp_path, "tohaku-cdc")["max_id"] == 30
    assert latest_backup_meta(tmp_path, "tohaku-cdc-none") is None
    assert latest_backup_meta(tmp_path / "missing", "tohaku-cdc") is None


def test_backup_lag_counts_schema_ids_missing_from_the_newest_backup(tmp_path):
    from tohaku_cdc.metrics import backup_lag_ids

    _meta(tmp_path, "tohaku-cdc-20261003T000000Z", 31)
    assert backup_lag_ids(_registry_with_newest_id(40), tmp_path, "tohaku-cdc") == 9
    assert backup_lag_ids(_registry_with_newest_id(31), tmp_path, "tohaku-cdc") == 0


def test_backup_lag_is_every_id_when_no_backup_exists_and_unknown_when_registry_is_down(tmp_path):
    from tohaku_cdc.metrics import backup_lag_ids

    assert backup_lag_ids(_registry_with_newest_id(40), tmp_path, "tohaku-cdc") == 40
    assert backup_lag_ids(_registry_with_newest_id(0), tmp_path, "tohaku-cdc") == 0

    def refuse(request):
        raise httpx.ConnectError("down")

    down = httpx.Client(base_url="http://registry:8080", transport=httpx.MockTransport(refuse))
    assert backup_lag_ids(down, tmp_path, "tohaku-cdc") is None


def test_backup_lag_metric_is_rendered_only_when_known():
    body = {"connector": {"state": "RUNNING"}, "tasks": [{"id": 0, "state": "RUNNING"}]}
    ok = client_for(lambda r: httpx.Response(200, json=body))
    assert "tohaku_registry_backup_lag_ids 9" in collect_status(
        SETTINGS, ok, registry_up=True, backup_lag=9
    )
    assert "tohaku_registry_backup_lag_ids" not in collect_status(
        SETTINGS, ok, registry_up=True, backup_lag=None
    )


def test_status_settings_read_the_backup_location():
    settings = load_status_settings(
        {"TOHAKU_REGISTRY_BACKUP_DIR": "/backups", "TOHAKU_REGISTRY_BACKUP_PROJECT": "p1"}
    )
    assert (settings.backup_dir, settings.backup_project) == ("/backups", "p1")
    assert load_status_settings({}).backup_dir is None

"""REST-only Connect status exporter and postgres_exporter slot query rendering.

The exporter never receives source credentials and never repeats the last good state:
every scrape asks Connect REST again and a failed read publishes scrape_success 0 only.
"""

import re
import time
from collections.abc import Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import yaml

from .connect_api import ConnectClient
from .registry import latest_backup_meta, registry_stats
from .settings import CdcError, ConnectorStatus, StatusSettings

STATES = ("UNASSIGNED", "RUNNING", "PAUSED", "STOPPED", "FAILED", "RESTARTING", "UNKNOWN")
HTTP_TIMEOUT_S = 5
_SLOT_QUERY = """SELECT '{slot}' AS slot, current_database() AS database,
       CASE WHEN s.slot_name IS NOT NULL THEN 1 ELSE 0 END AS present,
       CASE WHEN s.active THEN 1 ELSE 0 END AS active,
       CASE WHEN s.restart_lsn IS NOT NULL AND s.confirmed_flush_lsn IS NOT NULL
            THEN 1 ELSE 0 END AS lsn_available,
       pg_wal_lsn_diff(pg_current_wal_lsn(), s.restart_lsn) AS retained_bytes,
       pg_wal_lsn_diff(pg_current_wal_lsn(), s.confirmed_flush_lsn) AS confirmed_lag_bytes,
       CASE WHEN s.wal_status = 'lost' THEN 1 ELSE 0 END AS lost,
       pg_size_bytes(current_setting('max_slot_wal_keep_size')) AS wal_budget_bytes
FROM (SELECT 1) AS anchor
LEFT JOIN pg_replication_slots s
  ON s.slot_name = '{slot}' AND s.database = current_database()"""
_SLOT_METRICS = (
    ("slot", "LABEL", "Configured replication slot"),
    ("database", "LABEL", "Database the exporter is connected to"),
    ("present", "GAUGE", "1 when the configured slot exists"),
    ("active", "GAUGE", "1 when a consumer is attached to the slot"),
    (
        "lsn_available",
        "GAUGE",
        "1 when restart and confirmed LSN are known; gate byte metrics on it",
    ),
    ("retained_bytes", "GAUGE", "WAL bytes retained by the slot restart_lsn"),
    ("confirmed_lag_bytes", "GAUGE", "WAL bytes between current LSN and confirmed_flush_lsn"),
    ("lost", "GAUGE", "1 when the slot wal_status is lost"),
    ("wal_budget_bytes", "GAUGE", "max_slot_wal_keep_size in bytes; -1 means unlimited"),
)


def _label(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9._-]+", value):
        raise CdcError("CONFIG", "Invalid metric label value")
    return value


def render_status_metrics(
    status: ConnectorStatus | None, scrape_ok: bool, *, connector_name: str = "tohaku-payments-cdc"
) -> str:
    connector = _label(connector_name)
    ok = scrape_ok and status is not None
    lines = [
        "# HELP tohaku_connect_status_scrape_success 1 when Connect REST status was read in this scrape",
        "# TYPE tohaku_connect_status_scrape_success gauge",
        f"tohaku_connect_status_scrape_success {int(ok)}",
    ]
    if ok:
        lines += [
            "# HELP tohaku_connect_state 1 for the current state of the connector or task",
            "# TYPE tohaku_connect_state gauge",
        ]
        members = [("connector", status.connector_state)] + [
            (str(i), s) for i, s in enumerate(status.task_states)
        ]
        for task, state in members:
            current = state if state in STATES else "UNKNOWN"
            for candidate in STATES:
                lines.append(
                    f'tohaku_connect_state{{connector="{connector}",task="{task}",state="{candidate}"}} '
                    f"{int(candidate == current)}"
                )
    return "\n".join(lines) + "\n"


def probe_registry(registry_url: str, client: httpx.Client) -> bool:
    """1 only when the registry answers a storage-backed query (system info alone can answer while
    registry-db is down); a hung or refusing registry is down."""
    try:
        return (
            client.get(
                registry_url.rstrip("/") + "/apis/registry/v3/search/versions",
                params={"limit": 1},
                timeout=3,
            ).status_code
            == 200
        )
    except httpx.HTTPError:
        return False


def backup_lag_ids(client: httpx.Client, backup_dir: str, project: str) -> int | None:
    """Schema ids newer than the newest backup (0 = the backup covers every schema); None when the
    registry cannot be read. No backup at all counts every id as missing."""
    try:
        newest = registry_stats(client)[0]
        meta = latest_backup_meta(backup_dir, project)
    except CdcError:
        return None
    return max(0, newest - (int(meta["max_id"]) if meta else 0))


def _registry_lines(registry_up: bool | None, backup_lag: int | None = None) -> str:
    if registry_up is None:
        return ""
    lag = (
        ""
        if backup_lag is None
        else "# HELP tohaku_registry_backup_lag_ids Schema ids in the registry that the newest backup does not hold\n"
        "# TYPE tohaku_registry_backup_lag_ids gauge\n"
        + f"tohaku_registry_backup_lag_ids {backup_lag}\n"
    )
    return lag + (
        "# HELP tohaku_registry_up 1 when the schema registry answered in this scrape\n"
        "# TYPE tohaku_registry_up gauge\n" + f"tohaku_registry_up {int(registry_up)}\n"
    )


def collect_status(
    settings: StatusSettings,
    api: ConnectClient,
    registry_up: bool | None = None,
    backup_lag: int | None = None,
) -> str:
    try:
        status = api.get_status(settings.connector_name, deadline=time.monotonic() + HTTP_TIMEOUT_S)
    except CdcError:
        return render_status_metrics(
            None, False, connector_name=settings.connector_name
        ) + _registry_lines(registry_up, backup_lag)
    return render_status_metrics(
        status, True, connector_name=settings.connector_name
    ) + _registry_lines(registry_up, backup_lag)


def load_status_settings(env: Mapping[str, str]) -> StatusSettings:
    return StatusSettings(
        env.get("TOHAKU_CONNECT_URL") or "http://connect:8083",
        _label(env.get("TOHAKU_CONNECTOR_NAME") or "tohaku-payments-cdc"),
        env.get("TOHAKU_REGISTRY_URL") or None,
        env.get("TOHAKU_REGISTRY_BACKUP_DIR") or None,
        _label(env.get("TOHAKU_REGISTRY_BACKUP_PROJECT") or "tohaku-cdc"),
    )


def serve_status(settings: StatusSettings, port: int = 9405) -> None:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404)
                return
            with httpx.Client(timeout=HTTP_TIMEOUT_S, trust_env=False) as client:
                registry_up = (
                    probe_registry(settings.registry_url, client) if settings.registry_url else None
                )
                lag = None
                if registry_up and settings.backup_dir:
                    lag = backup_lag_ids(
                        httpx.Client(
                            base_url=settings.registry_url, timeout=HTTP_TIMEOUT_S, trust_env=False
                        ),
                        settings.backup_dir,
                        settings.backup_project,
                    )
                body = collect_status(
                    settings, ConnectClient(settings.connect_url, client), registry_up, lag
                ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    ThreadingHTTPServer(("", port), Handler).serve_forever()


class _BlockDumper(yaml.SafeDumper):
    """Write the multi-line query as a readable literal block."""


_BlockDumper.add_representer(
    str,
    lambda dumper, value: dumper.represent_scalar(
        "tag:yaml.org,2002:str", value, style="|" if "\n" in value else None
    ),
)


def render_pg_queries(slot_name: str) -> str:
    if not re.fullmatch(r"[a-z0-9_]+", slot_name):
        raise CdcError("CONFIG", "Slot name must match [a-z0-9_]+")
    config = {
        "tohaku_pg_slot": {
            "query": _SLOT_QUERY.format(slot=slot_name),
            "master": True,
            "metrics": [
                {name: {"usage": usage, "description": description}}
                for name, usage, description in _SLOT_METRICS
            ],
        }
    }
    return "# Generated by `tohaku-cdc render-monitoring`; do not edit by hand.\n" + yaml.dump(
        config, Dumper=_BlockDumper, sort_keys=False
    )

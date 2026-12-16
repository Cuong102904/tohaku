"""Alert delivery end to end: Alertmanager -> SMTP -> Mailpit (spec 2026-12-15-alert-email-delivery §5.7).

Needs the `monitoring` profile's alertmanager and mailpit services:

    docker compose --profile monitoring up -d alertmanager mailpit
    uv run --no-project --with pytest --with httpx pytest -q infra/monitoring/tests/test_alert_email.py

Ports follow TOHAKU_ALERTMANAGER_PORT / TOHAKU_MAILPIT_PORT (defaults 19093 / 18025). The tests
clear the Mailpit inbox: Mailpit is a local fake inbox, never a real one. Never point them at a
shared Alertmanager: test 3 posts alerts named like the real ReconFeeNotReadyBy07/08.
"""

from __future__ import annotations

import os
import re
import subprocess
import time
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest

AM = f"http://127.0.0.1:{os.environ.get('TOHAKU_ALERTMANAGER_PORT', '19093')}"
MAILPIT = f"http://127.0.0.1:{os.environ.get('TOHAKU_MAILPIT_PORT', '18025')}"


def _up(url: str) -> bool:
    try:
        return httpx.get(url, timeout=3).status_code == 200
    except httpx.HTTPError:
        return False


pytestmark = pytest.mark.skipif(
    not (_up(f"{AM}/-/ready") and _up(f"{MAILPIT}/api/v1/messages")),
    reason="alertmanager and mailpit not running (docker compose --profile monitoring up -d alertmanager mailpit)",
)


def _iso(t: datetime) -> str:
    return t.isoformat().replace("+00:00", "Z")


def _post(labels: dict[str, str], *, resolved: bool = False) -> None:
    now = datetime.now(UTC)
    alert = {
        "labels": labels,
        "annotations": {"summary": "delivery test"},
        "startsAt": _iso(now - timedelta(minutes=1)),
    }
    if resolved:
        alert["endsAt"] = _iso(now)
    httpx.post(f"{AM}/api/v2/alerts", json=[alert], timeout=5).raise_for_status()


def _wait_for_subject(*parts: str, timeout: float = 60) -> list[str]:
    """Subjects of the inbox once one contains every part; fails after ``timeout`` seconds."""
    deadline = time.monotonic() + timeout
    subjects: list[str] = []
    while time.monotonic() < deadline:
        messages = httpx.get(f"{MAILPIT}/api/v1/messages", timeout=5).json()["messages"]
        subjects = [m["Subject"] for m in messages]
        if any(all(p in s for p in parts) for s in subjects):
            return subjects
        time.sleep(2)
    pytest.fail(f"no mail with {parts} within {timeout}s; inbox: {subjects}")


@pytest.fixture
def run_id() -> str:
    httpx.delete(f"{MAILPIT}/api/v1/messages", timeout=5).raise_for_status()
    return uuid.uuid4().hex


def test_firing_then_resolved_email(run_id: str) -> None:
    labels = {"alertname": "TohakuEmailSmokeTest", "severity": "warning", "run_id": run_id}

    _post(labels)
    subjects = _wait_for_subject("[FIRING:WARNING]", "TohakuEmailSmokeTest")
    # Other alerts may be firing on the same stack: count only this test's mails.
    firing = [x for x in subjects if "[FIRING" in x and "TohakuEmailSmokeTest" in x]
    assert len(firing) == 1, subjects  # one group, one mail

    _post(labels, resolved=True)
    _wait_for_subject("[RESOLVED]", "TohakuEmailSmokeTest")


def test_critical_severity_is_in_the_subject(run_id: str) -> None:
    _post({"alertname": "TohakuEmailSmokeTest", "severity": "critical", "run_id": run_id})
    _wait_for_subject("[FIRING:CRITICAL]", "TohakuEmailSmokeTest")
    _post(
        {"alertname": "TohakuEmailSmokeTest", "severity": "critical", "run_id": run_id},
        resolved=True,
    )
    # Wait for our own resolved mail, so it cannot land in the next test's inbox.
    _wait_for_subject("[RESOLVED]", "TohakuEmailSmokeTest")


def _state(alertname: str, run_id: str) -> dict:
    alerts = httpx.get(
        f"{AM}/api/v2/alerts",
        params={"filter": [f'alertname="{alertname}"', f'run_id="{run_id}"']},
        timeout=5,
    ).json()
    assert len(alerts) == 1, alerts
    return alerts[0]["status"]


def test_by08_mutes_by07_but_by07_alone_is_sent(run_id: str) -> None:
    job = {"job": "recon_fee_dbt_job", "run_id": run_id}
    by07 = {"alertname": "ReconFeeNotReadyBy07", "severity": "warning", **job}
    by08 = {"alertname": "ReconFeeNotReadyBy08", "severity": "critical", **job}
    try:
        _post(by07)
        time.sleep(1)
        assert _state("ReconFeeNotReadyBy07", run_id)["state"] == "active"

        _post(by08)
        time.sleep(1)
        status = _state("ReconFeeNotReadyBy07", run_id)
        assert status["state"] == "suppressed" and status["inhibitedBy"], status
        assert _state("ReconFeeNotReadyBy08", run_id)["state"] == "active"
    finally:
        _post(by07, resolved=True)
        _post(by08, resolved=True)


def test_by08_of_another_job_does_not_mute_by07(run_id: str) -> None:
    by07 = {"alertname": "ReconFeeNotReadyBy07", "severity": "warning", "run_id": run_id}
    by08 = {"alertname": "ReconFeeNotReadyBy08", "severity": "critical", "run_id": run_id}
    by07["job"], by08["job"] = "recon_fee_dbt_job", "another_job"  # inhibit is equal: [job]
    try:
        _post(by07)
        _post(by08)
        time.sleep(1)
        assert _state("ReconFeeNotReadyBy07", run_id)["state"] == "active"
    finally:
        _post(by07, resolved=True)
        _post(by08, resolved=True)


def _email_failures() -> float:
    metrics = httpx.get(f"{AM}/metrics", timeout=5).text
    # one series per failure reason: sum them
    found = re.findall(
        r'^alertmanager_notifications_failed_total\{[^}]*integration="email"[^}]*\} (\S+)$',
        metrics,
        re.M,
    )
    return sum(map(float, found))


def test_smtp_down_counts_failed_email(run_id: str) -> None:
    """The counter AlertEmailFailing watches rises when the SMTP server is unreachable."""
    compose = ["docker", "compose", "--profile", "monitoring"]
    before = _email_failures()
    subprocess.run([*compose, "stop", "mailpit"], check=True, capture_output=True)
    labels = {"alertname": "TohakuEmailSmokeTest", "severity": "warning", "run_id": run_id}
    try:
        _post(labels)
        deadline = time.monotonic() + 90
        while _email_failures() <= before and time.monotonic() < deadline:
            time.sleep(2)
        assert _email_failures() > before
    finally:
        _post(labels, resolved=True)
        subprocess.run([*compose, "start", "mailpit"], check=True, capture_output=True)
        for _ in range(30):
            if _up(f"{MAILPIT}/api/v1/messages"):
                break
            time.sleep(1)

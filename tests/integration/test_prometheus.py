"""Prometheus on the running stack: every target scraped, every rule loaded."""

import json
import os
import time
import urllib.request
from typing import Any

import pytest

pytestmark = pytest.mark.integration

EXPECTED_JOBS = {
    "prometheus",
    "web",
    "pypi-processor",
    "postgres-sink",
    "kafka",
    "postgres",
    "celery",
}
EXPECTED_ALERTS = {
    "TargetDown",
    "ConsumerLagHigh",
    "NoSuccessfulSync",
    "ServerErrorRatioHigh",
}


def prometheus(path: str) -> dict[str, Any]:
    """GET one Prometheus API path and return its `data`."""
    host = f"localhost:{os.environ.get('PROMETHEUS_PORT', '9090')}"
    # Fixed http scheme and our own host, so S310's file:// worry doesn't apply.
    with urllib.request.urlopen(f"http://{host}{path}", timeout=10) as response:
        return json.load(response)["data"]


def test_every_configured_job_is_scraped_and_up() -> None:
    targets = prometheus("/api/v1/targets")["activeTargets"]

    health = {t["labels"]["job"]: (t["health"], t["lastError"]) for t in targets}

    assert set(health) == EXPECTED_JOBS
    assert {job: h for job, h in health.items() if h[0] != "up"} == {}


def test_every_alerting_rule_is_loaded_and_evaluates() -> None:
    groups = prometheus("/api/v1/rules")["groups"]

    rules = {r["name"]: r["health"] for g in groups for r in g["rules"]}

    assert set(rules) == EXPECTED_ALERTS
    assert {name: h for name, h in rules.items() if h != "ok"} == {}


def wait_for_series(query: str, timeout_seconds: float = 60) -> list[Any]:
    """Poll until the query returns a series: Prometheus only scrapes every 15s."""
    deadline = time.monotonic() + timeout_seconds
    while True:
        result = prometheus(f"/api/v1/query?query={query}")["result"]
        if result or time.monotonic() >= deadline:
            return result
        time.sleep(2)


def test_pipeline_ingest_and_lag_series_exist_for_the_dashboards_to_use() -> None:
    for query in (
        "osv_pipeline_batches_total",
        "osv_ingest_last_success_timestamp_seconds",
        "kafka_consumergroup_lag",
        "pg_stat_user_tables_n_live_tup",
        "celery_worker_up",
    ):
        assert wait_for_series(query), f"{query} has no series"

from datetime import UTC, datetime
from unittest.mock import patch

import pytest
from django.db import OperationalError
from prometheus_client import CollectorRegistry

from ingestion.models import IngestRun
from ingestion.run_metrics import IngestRunCollector

pytestmark = pytest.mark.django_db

FINISHED = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def sample(registry: CollectorRegistry, name: str, **labels: str) -> float | None:
    """Read one value the way Prometheus would see it."""
    return registry.get_sample_value(name, labels)


def scrape() -> CollectorRegistry:
    """A fresh registry holding only the collector under test."""
    registry = CollectorRegistry()
    registry.register(IngestRunCollector())
    return registry


def run(ecosystem: str, status: IngestRun.Status, finished: datetime | None) -> None:
    """Store one run."""
    IngestRun.objects.create(
        ecosystem=ecosystem,
        mode=IngestRun.Mode.SYNC,
        status=status,
        source="test",
        finished_at=finished,
    )


def test_with_no_runs_only_the_up_marker_is_reported() -> None:
    registry = scrape()

    assert sample(registry, "osv_ingest_collector_up") == 1
    assert sample(registry, "osv_ingest_last_success_timestamp_seconds") is None


def test_runs_are_counted_by_ecosystem_and_status() -> None:
    run("PyPI", IngestRun.Status.SUCCEEDED, FINISHED)
    run("PyPI", IngestRun.Status.SUCCEEDED, FINISHED)
    run("PyPI", IngestRun.Status.FAILED, FINISHED)

    registry = scrape()

    assert (
        sample(registry, "osv_ingest_runs_total", ecosystem="PyPI", status="succeeded")
        == 2
    )
    assert (
        sample(registry, "osv_ingest_runs_total", ecosystem="PyPI", status="failed")
        == 1
    )


def test_last_success_is_the_latest_succeeded_run_and_ignores_failures() -> None:
    later = datetime(2026, 12, 2, tzinfo=UTC)
    run("PyPI", IngestRun.Status.SUCCEEDED, FINISHED)
    run("PyPI", IngestRun.Status.FAILED, later)
    run("PyPI", IngestRun.Status.RUNNING, None)

    registry = scrape()

    assert sample(
        registry, "osv_ingest_last_success_timestamp_seconds", ecosystem="PyPI"
    ) == pytest.approx(FINISHED.timestamp())


def test_an_ecosystem_that_never_succeeded_has_no_timestamp() -> None:
    run("Maven", IngestRun.Status.FAILED, FINISHED)

    registry = scrape()

    assert (
        sample(registry, "osv_ingest_last_success_timestamp_seconds", ecosystem="Maven")
        is None
    )


def test_a_database_failure_reports_down_instead_of_raising() -> None:
    registry = scrape()

    # Collection happens on read, so the failure has to be in place while reading.
    with patch.object(
        IngestRunCollector, "_run_counts", side_effect=OperationalError("down")
    ):
        up = sample(registry, "osv_ingest_collector_up")
        runs = sample(registry, "osv_ingest_runs_total")

    assert up == 0
    assert runs is None

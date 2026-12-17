"""Ingest run metrics, read from IngestRun when Prometheus scrapes."""

from collections.abc import Iterable

from django.db import DatabaseError
from django.db.models import Count, Max
from loguru import logger
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric
from prometheus_client.registry import Collector

from ingestion.models import IngestRun


class IngestRunCollector(Collector):
    """Report freshness and run outcomes from the table that already records them."""

    def describe(self) -> Iterable[Metric]:
        """Say nothing up front, or registering would run the queries an extra time."""
        return []

    def collect(self) -> Iterable[Metric]:
        """Yield the run metrics, or only a down marker if the database fails."""
        up = GaugeMetricFamily(
            "osv_ingest_collector_up",
            "1 if the last scrape could read IngestRun, 0 if the database failed.",
        )
        try:
            families = [*self._last_success(), *self._run_counts()]
        except DatabaseError:
            logger.exception("could not read IngestRun for metrics")
            up.add_metric([], 0)
            return [up]
        up.add_metric([], 1)
        return [up, *families]

    def _last_success(self) -> list[Metric]:
        """A timestamp, so Prometheus computes the age and a missed scrape shows."""
        gauge = GaugeMetricFamily(
            "osv_ingest_last_success_timestamp_seconds",
            "When the latest succeeded run finished, per ecosystem.",
            labels=["ecosystem"],
        )
        rows = (
            IngestRun.objects.filter(
                status=IngestRun.Status.SUCCEEDED, finished_at__isnull=False
            )
            .values("ecosystem")
            .annotate(latest=Max("finished_at"))
        )
        for row in rows:
            gauge.add_metric([row["ecosystem"]], row["latest"].timestamp())
        return [gauge]

    def _run_counts(self) -> list[Metric]:
        """Runs are never deleted, so the row counts only grow and work as counters."""
        counter = CounterMetricFamily(
            "osv_ingest_runs",
            "Ingest runs by ecosystem and status.",
            labels=["ecosystem", "status"],
        )
        rows = IngestRun.objects.values("ecosystem", "status").annotate(n=Count("id"))
        for row in rows:
            counter.add_metric([row["ecosystem"], row["status"]], row["n"])
        return [counter]

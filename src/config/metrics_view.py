import os

from django.http import HttpRequest, HttpResponse
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    CollectorRegistry,
    generate_latest,
)
from prometheus_client.multiprocess import MultiProcessCollector

from ingestion.run_metrics import IngestRunCollector


def _process_metrics() -> bytes:
    """Request and OPA metrics; each worker holds some, so merge their files."""
    if "PROMETHEUS_MULTIPROC_DIR" not in os.environ:
        return generate_latest(REGISTRY)
    registry = CollectorRegistry()
    MultiProcessCollector(registry)
    return generate_latest(registry)


def _run_metrics() -> bytes:
    """Computed from the database per scrape, so no worker owns them."""
    registry = CollectorRegistry()
    registry.register(IngestRunCollector())
    return generate_latest(registry)


def metrics(request: HttpRequest) -> HttpResponse:
    """Expose Prometheus metrics, open like the rest of the API (see the README gap)."""
    body = _process_metrics() + _run_metrics()
    return HttpResponse(body, content_type=CONTENT_TYPE_LATEST)

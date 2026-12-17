from pathlib import Path

import pytest
from django.test import Client
from django.urls import reverse


@pytest.mark.django_db
def test_metrics_exposes_run_metrics_and_request_counts() -> None:
    client = Client()
    client.get(reverse("healthz"))

    response = client.get(reverse("metrics"))

    body = response.content.decode()
    assert response.status_code == 200
    assert "osv_ingest_collector_up 1.0" in body
    assert "django_http_requests_total_by_view_transport_method_total" in body


@pytest.mark.django_db
def test_metrics_merges_worker_files_when_a_multiprocess_directory_is_set(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("PROMETHEUS_MULTIPROC_DIR", str(tmp_path))

    response = Client().get(reverse("metrics"))

    assert response.status_code == 200
    assert "osv_ingest_collector_up 1.0" in response.content.decode()

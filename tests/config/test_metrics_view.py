import os
import subprocess
import sys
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


def write_worker_counter(directory: Path, name: str, amount: int) -> None:
    """Count in a separate process, as a gunicorn worker would, into its own file."""
    # prometheus_client picks file-backed storage when it is imported, so this has to
    # be a fresh interpreter with the directory already set, like a forked worker.
    script = (
        "from prometheus_client import Counter; "
        f"Counter({name!r}, 'test').inc({amount})"
    )
    env = os.environ | {"PROMETHEUS_MULTIPROC_DIR": str(directory)}
    subprocess.run([sys.executable, "-c", script], env=env, check=True)  # noqa: S603


@pytest.mark.django_db
def test_metrics_merges_worker_files_when_a_multiprocess_directory_is_set(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    write_worker_counter(tmp_path, "osv_test_worker_one", 2)
    write_worker_counter(tmp_path, "osv_test_worker_two", 3)
    monkeypatch.setenv("PROMETHEUS_MULTIPROC_DIR", str(tmp_path))

    body = Client().get(reverse("metrics")).content.decode()

    # Both workers' counters, read from their files, plus the run metrics.
    assert "osv_test_worker_one_total 2.0" in body
    assert "osv_test_worker_two_total 3.0" in body
    assert "osv_ingest_collector_up 1.0" in body

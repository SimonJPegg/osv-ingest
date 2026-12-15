import pytest
from django.test import Client
from django.urls import reverse

from ingestion.models import IngestRun

pytestmark = pytest.mark.django_db


def make_run(status: str) -> IngestRun:
    """A bulk run in the given status."""
    return IngestRun.objects.create(
        ecosystem="PyPI", mode=IngestRun.Mode.BULK, source="pypi_all.zip", status=status
    )


def test_runs_can_be_filtered_by_status(admin_client: Client) -> None:
    make_run(IngestRun.Status.SUCCEEDED)
    make_run(IngestRun.Status.FAILED)
    response = admin_client.get(
        reverse("admin:ingestion_ingestrun_changelist"), {"status": "failed"}
    )
    assert response.status_code == 200
    assert response.context["cl"].result_count == 1


def test_a_run_can_be_viewed_but_not_changed_or_deleted(admin_client: Client) -> None:
    run = make_run(IngestRun.Status.SUCCEEDED)
    change = reverse("admin:ingestion_ingestrun_change", args=[run.pk])
    delete = reverse("admin:ingestion_ingestrun_delete", args=[run.pk])
    assert admin_client.get(change).status_code == 200
    assert admin_client.post(change, {"status": "failed"}).status_code == 403
    assert admin_client.post(delete, {"post": "yes"}).status_code == 403
    run.refresh_from_db()
    assert run.status == IngestRun.Status.SUCCEEDED


def test_runs_cannot_be_added(admin_client: Client) -> None:
    assert admin_client.get(reverse("admin:ingestion_ingestrun_add")).status_code == 403

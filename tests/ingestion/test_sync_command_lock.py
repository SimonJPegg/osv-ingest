import pytest
from django.core.management.base import CommandError
from pytest import MonkeyPatch

from ingestion.exceptions import NoBaselineError
from ingestion.jobs import run_sync
from ingestion.models import IngestRun
from tests.ingestion.test_locks import hold_on_other_session


@pytest.mark.django_db
def test_the_command_refuses_to_overlap_a_running_ingest(
    monkeypatch: MonkeyPatch,
) -> None:
    called: list[str] = []
    monkeypatch.setattr(
        "ingestion.jobs.run_sync_job",
        lambda eco: called.append(eco) or IngestRun(),
    )
    other, _ = hold_on_other_session("PyPI")
    try:
        with pytest.raises(CommandError, match="another ingest for PyPI"):
            run_sync("PyPI")
    finally:
        other.close()

    assert called == []


@pytest.mark.django_db
def test_the_command_reports_a_missing_baseline_plainly(
    monkeypatch: MonkeyPatch,
) -> None:
    def refuse(ecosystem: str) -> IngestRun:
        raise NoBaselineError()

    monkeypatch.setattr("ingestion.jobs.run_sync_job", refuse)

    with pytest.raises(CommandError, match="no baseline"):
        run_sync("PyPI")

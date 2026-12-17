import pytest
from celery import Celery
from celery.result import EagerResult
from django.conf import settings
from pytest import MonkeyPatch

from config.celery import app
from ingestion import tasks  # noqa: F401  (registers the task on the app)
from ingestion.exceptions import NoBaselineError
from ingestion.models import IngestRun
from osv_errors import StateError
from tests.ingestion.test_locks import hold_on_other_session


def run_task(ecosystem: str) -> EagerResult:
    """Run the scheduled task in-process, the way beat would send it."""
    return app.tasks["ingestion.tasks.sync_ecosystem"].apply(args=[ecosystem])


def fake_sync(monkeypatch: MonkeyPatch, calls: list[str]) -> None:
    """Replace the real-client sync with a recorder that returns a run."""

    def sync(ecosystem: str) -> IngestRun:
        calls.append(ecosystem)
        return IngestRun(pk=42, ecosystem=ecosystem)

    monkeypatch.setattr("ingestion.tasks.run_sync_job", sync)


@pytest.mark.django_db
def test_the_task_syncs_the_ecosystem_it_is_given(monkeypatch: MonkeyPatch) -> None:
    calls: list[str] = []
    fake_sync(monkeypatch, calls)

    result = run_task("PyPI")

    assert calls == ["PyPI"]
    assert result.get() == 42


@pytest.mark.django_db
def test_a_task_that_finds_the_lock_held_skips_without_syncing(
    monkeypatch: MonkeyPatch,
) -> None:
    calls: list[str] = []
    fake_sync(monkeypatch, calls)
    other, _ = hold_on_other_session("PyPI")
    try:
        result = run_task("PyPI")
    finally:
        other.close()

    assert calls == []
    assert result.get() is None
    assert IngestRun.objects.count() == 0


@pytest.mark.django_db
def test_the_lock_is_released_after_the_task(monkeypatch: MonkeyPatch) -> None:
    fake_sync(monkeypatch, [])
    run_task("PyPI")

    other, won = hold_on_other_session("PyPI")
    other.close()

    assert won is True


@pytest.mark.django_db
def test_a_failure_propagates_and_still_releases_the_lock(
    monkeypatch: MonkeyPatch,
) -> None:
    def fail(ecosystem: str) -> IngestRun:
        raise NoBaselineError()

    monkeypatch.setattr("ingestion.tasks.run_sync_job", fail)

    result = run_task("PyPI")

    assert result.failed()
    # In eager mode Celery can't rebuild a leaf class that takes no arguments, so it
    # hands back the nearest base it can pickle: the category, with the same message.
    # (The real worker's log still names the leaf, inside UnpickleableExceptionWrapper.)
    assert isinstance(result.result, StateError)
    assert str(result.result) == str(NoBaselineError())
    other, won = hold_on_other_session("PyPI")
    other.close()
    assert won is True


def test_the_task_is_registered_under_the_name_the_schedule_uses() -> None:
    entry = settings.CELERY_BEAT_SCHEDULE["sync-pypi"]

    assert entry["task"] in app.tasks


def test_the_schedule_syncs_pypi_every_five_minutes() -> None:
    assert settings.CELERY_BEAT_SCHEDULE["sync-pypi"] == {
        "task": "ingestion.tasks.sync_ecosystem",
        "schedule": 300.0,
        "args": ["PyPI"],
    }


def test_only_json_is_accepted_and_results_are_not_kept() -> None:
    assert isinstance(app, Celery)
    assert app.conf.accept_content == ["json"]
    assert app.conf.task_serializer == "json"
    assert app.conf.task_ignore_result is True
    assert app.conf.broker_connection_retry_on_startup is True

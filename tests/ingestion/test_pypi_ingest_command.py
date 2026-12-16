from io import StringIO
from pathlib import Path
from typing import Any

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from pytest import MonkeyPatch

from ingestion.models import IngestRun


def fake_run(error: str = "") -> IngestRun:
    """An unsaved run, which is all the command prints from."""
    return IngestRun(fetched=3, published=3, error=error)


def called(
    monkeypatch: MonkeyPatch, name: str, error: str = ""
) -> list[tuple[Any, ...]]:
    """Replace one job function with a recorder."""
    calls: list[tuple[Any, ...]] = []

    def job(*args: Any) -> IngestRun:
        calls.append(args)
        return fake_run(error)

    monkeypatch.setattr(f"ingestion.management.commands.pypi_ingest.{name}", job)
    return calls


def test_with_no_option_it_downloads(monkeypatch: MonkeyPatch) -> None:
    download = called(monkeypatch, "run_download_ingest")
    out = StringIO()

    call_command("pypi_ingest", stdout=out)

    assert download == [("PyPI",)]
    assert "published 3 of 3" in out.getvalue()


def test_zip_uses_the_local_file(monkeypatch: MonkeyPatch) -> None:
    zipped = called(monkeypatch, "run_zip_ingest")

    call_command("pypi_ingest", "--zip", "x.zip", stdout=StringIO())

    assert zipped == [("PyPI", Path("x.zip"))]


def test_sync_runs_the_incremental_job(monkeypatch: MonkeyPatch) -> None:
    synced = called(monkeypatch, "run_sync")

    call_command("pypi_ingest", "--sync", stdout=StringIO())

    assert synced == [("PyPI",)]


def test_a_run_that_skipped_things_says_so(monkeypatch: MonkeyPatch) -> None:
    called(
        monkeypatch, "run_sync", error="1 not fetched (will be retried next sync): B"
    )
    out = StringIO()

    call_command("pypi_ingest", "--sync", stdout=out)

    assert "1 not fetched" in out.getvalue()


def test_zip_and_sync_together_are_refused(monkeypatch: MonkeyPatch) -> None:
    called(monkeypatch, "run_sync")

    with pytest.raises(CommandError):
        call_command("pypi_ingest", "--zip", "x.zip", "--sync")

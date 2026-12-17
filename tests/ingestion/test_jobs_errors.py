from collections.abc import Callable
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from django.core.management.base import CommandError
from pytest import MonkeyPatch

from ingestion import jobs
from ingestion.exceptions import (
    BaselineExistsError,
    ExportDownloadError,
    FeedUnavailableError,
    IngestAlreadyRunningError,
    NoBaselineError,
)
from messaging.exceptions import (
    MessageDeserialisationError,
    PublishIncompleteError,
    SchemaNotFoundError,
)

# One error from each category the wrappers translate, plus ones that used to escape
# as a traceback because no wrapper listed them.
OPERATOR_ERRORS = [
    BaselineExistsError(),
    NoBaselineError(),
    IngestAlreadyRunningError("PyPI"),
    SchemaNotFoundError(),
    FeedUnavailableError(),
    ExportDownloadError(),
    PublishIncompleteError(),
]


def raising(error: Exception) -> Callable[..., Any]:
    """A stand-in job that fails the way the real one would."""

    def fail(*args: object, **kwargs: object) -> None:
        raise error

    return fail


@contextmanager
def no_source() -> Any:
    """Stands in for opening OSV's bucket: nothing is fetched in these tests."""
    yield object()


def wire_fakes(monkeypatch: MonkeyPatch) -> None:
    """Replace the Kafka and registry wiring, so only the error mapping is tested."""
    monkeypatch.setattr(jobs, "registry_client", lambda: object())
    monkeypatch.setattr(jobs, "load_schema", lambda ref: ref)
    monkeypatch.setattr(jobs, "avro_serialiser", lambda *args: object())
    monkeypatch.setattr(jobs, "make_producer", lambda client_id: object())
    monkeypatch.setattr(jobs, "osv_source", no_source)


@pytest.mark.parametrize("error", OPERATOR_ERRORS, ids=type)
def test_a_zip_ingest_failure_the_operator_must_act_on_is_a_clean_command_error(
    monkeypatch: MonkeyPatch, error: Exception
) -> None:
    wire_fakes(monkeypatch)
    monkeypatch.setattr(jobs, "ingest_zip", raising(error))

    with pytest.raises(CommandError, match=str(error)):
        jobs.run_zip_ingest("PyPI", Path("/nowhere.zip"))


@pytest.mark.parametrize("error", OPERATOR_ERRORS, ids=type)
def test_a_download_ingest_failure_is_a_clean_command_error(
    monkeypatch: MonkeyPatch, error: Exception
) -> None:
    wire_fakes(monkeypatch)
    monkeypatch.setattr(jobs, "ingest_download", raising(error))

    with pytest.raises(CommandError, match=str(error)):
        jobs.run_download_ingest("PyPI")


@pytest.mark.parametrize("error", OPERATOR_ERRORS, ids=type)
def test_a_sync_failure_is_a_clean_command_error(
    monkeypatch: MonkeyPatch, error: Exception
) -> None:
    monkeypatch.setattr(jobs, "_sync_unless_running", raising(error))

    with pytest.raises(CommandError, match=str(error)):
        jobs.run_sync("PyPI")


def test_an_error_from_neither_category_is_not_hidden_as_a_command_error(
    monkeypatch: MonkeyPatch,
) -> None:
    """A record-level or unexpected failure keeps its traceback."""
    monkeypatch.setattr(
        jobs, "_sync_unless_running", raising(MessageDeserialisationError())
    )

    with pytest.raises(MessageDeserialisationError):
        jobs.run_sync("PyPI")

import zipfile
from datetime import UTC, datetime
from pathlib import Path

import pytest

from ingestion.exceptions import BaselineExistsError
from ingestion.models import IngestRun
from ingestion.runs import has_baseline, ingest_zip
from messaging.exceptions import PublishIncompleteError
from messaging.messages import RawRecord
from tests.messaging.fakes import FakeProducer

pytestmark = pytest.mark.django_db


def export_zip(tmp_path: Path) -> Path:
    """Two records with different modified times, like a tiny OSV export."""
    path = tmp_path / "all.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(
            "A-1.json", '{"id": "A-1", "modified": "2024-01-01T00:00:00Z"}'
        )
        archive.writestr(
            "B-2.json", '{"id": "B-2", "modified": "2026-06-01T00:00:00Z"}'
        )
    return path


def run_ingest(zip_path: Path, producer: FakeProducer) -> IngestRun:
    """Ingest with a fake producer and a trivial serialiser."""
    return ingest_zip(
        zip_path,
        ecosystem="PyPI",
        producer=producer,
        serialise=lambda r: r.payload.encode(),
    )


def only_run() -> IngestRun:
    """Every test here creates exactly one run; fetch it fresh from the DB."""
    return IngestRun.objects.get()


def test_a_delivered_run_succeeds_and_sets_the_cursor(tmp_path: Path) -> None:
    """Success records counts and the newest modified as the sync cursor."""
    run_ingest(export_zip(tmp_path), FakeProducer())

    run = only_run()
    assert (run.status, run.mode, run.fetched, run.published) == (
        "succeeded",
        "bulk",
        2,
        2,
    )
    assert run.cursor_after == datetime(2026, 6, 1, tzinfo=UTC)
    assert run.finished_at is not None


def test_records_carry_the_run_id(tmp_path: Path) -> None:
    """Later issues can point back at the run that published a record."""
    seen: list[int | None] = []

    def remember_run_id(record: RawRecord) -> bytes:
        seen.append(record.ingest_run_id)
        return b""

    ingest_zip(
        export_zip(tmp_path),
        ecosystem="PyPI",
        producer=FakeProducer(),
        serialise=remember_run_id,
    )

    assert seen == [only_run().pk, only_run().pk]


def test_an_incomplete_publish_fails_without_a_cursor(tmp_path: Path) -> None:
    """If Kafka didn't confirm everything, the next sync must not skip ahead."""
    with pytest.raises(PublishIncompleteError):
        run_ingest(export_zip(tmp_path), FakeProducer(undelivered=1))

    run = only_run()
    assert (run.status, run.cursor_after) == ("failed", None)
    assert "1 undelivered of 2" in run.error


def test_a_crash_mid_run_marks_it_failed(tmp_path: Path) -> None:
    """An exception still closes the run, with the reason, before propagating."""
    corrupt = tmp_path / "all.zip"
    corrupt.write_bytes(b"not a zip")

    with pytest.raises(zipfile.BadZipFile):
        run_ingest(corrupt, FakeProducer())

    run = only_run()
    assert (run.status, run.cursor_after) == ("failed", None)
    assert "BadZipFile" in run.error


def test_a_baseline_blocks_another_zip_bootstrap(tmp_path: Path) -> None:
    """Replaying an old export over synced data would regress the topic."""
    run_ingest(export_zip(tmp_path), FakeProducer())

    with pytest.raises(BaselineExistsError):
        run_ingest(export_zip(tmp_path), FakeProducer())
    assert IngestRun.objects.count() == 1


def test_a_failed_run_is_not_a_baseline(tmp_path: Path) -> None:
    """Only a successful run with a cursor counts; failures can be retried."""
    with pytest.raises(PublishIncompleteError):
        run_ingest(export_zip(tmp_path), FakeProducer(undelivered=2))

    assert not has_baseline("PyPI")


def test_baselines_are_per_ecosystem(tmp_path: Path) -> None:
    """PyPI's bootstrap says nothing about Debian's."""
    run_ingest(export_zip(tmp_path), FakeProducer())

    assert (has_baseline("PyPI"), has_baseline("Debian")) == (True, False)

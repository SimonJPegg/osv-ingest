import zipfile
from datetime import UTC, datetime
from pathlib import Path

import pytest

from ingestion.sources import read_modified, read_zip_records


def fixture_payload() -> str:
    """The real Django XSS advisory, as the bucket serves it."""
    path = Path(__file__).parents[1] / "fixtures" / "osv" / "GHSA-2m34-jcjv-45xf.json"
    return path.read_text()


def write_zip(path: Path, entries: dict[str, bytes]) -> Path:
    """Build a small export zip with exactly the entries a test needs."""
    with zipfile.ZipFile(path, "w") as archive:
        for name, data in entries.items():
            archive.writestr(name, data)
    return path


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (
            '{"modified": "2024-09-20T15:46:33.021684Z"}',
            datetime(2024, 9, 20, 15, 46, 33, 21684, tzinfo=UTC),
        ),
        (
            # Change-feed style nanoseconds: truncated to microseconds.
            '{"modified": "2026-12-14T06:00:14.575075945Z"}',
            datetime(2026, 12, 14, 6, 0, 14, 575075, tzinfo=UTC),
        ),
        ('{"id": "X"}', None),
        ("not json", None),
        ('["a", "list"]', None),
        ('{"modified": 12345}', None),
        ('{"modified": "yesterday"}', None),
        ('{"modified": "2024-09-20T15:46:33"}', None),
    ],
    ids=[
        "utc",
        "nanoseconds",
        "missing",
        "bad-json",
        "not-an-object",
        "not-a-string",
        "not-a-date",
        "naive",
    ],
)
def test_read_modified(payload: str, expected: datetime | None) -> None:
    """Only a readable, timezone-aware timestamp counts; anything else is None."""
    assert read_modified(payload) == expected


def test_zip_records_are_keyed_by_filename_and_untouched(tmp_path: Path) -> None:
    """The payload is published byte-for-byte, with provenance alongside."""
    payload = fixture_payload()
    zip_path = write_zip(
        tmp_path / "all.zip", {"GHSA-2m34-jcjv-45xf.json": payload.encode()}
    )

    [record] = read_zip_records(zip_path, ecosystem="PyPI", run_id=3)

    assert record.osv_id == "GHSA-2m34-jcjv-45xf"
    assert record.payload == payload
    assert record.modified == datetime(2024, 9, 20, 15, 46, 33, 21684, tzinfo=UTC)
    assert (record.ecosystem, record.source, record.ingest_run_id) == (
        "PyPI",
        str(zip_path),
        3,
    )


def test_unreadable_payloads_still_travel(tmp_path: Path) -> None:
    """Judging a broken record is the processor's job, so the source keeps it."""
    zip_path = write_zip(tmp_path / "all.zip", {"BROKEN-1.json": b"{not json"})

    [record] = read_zip_records(zip_path, ecosystem="PyPI", run_id=None)

    assert (record.osv_id, record.modified, record.payload) == (
        "BROKEN-1",
        None,
        "{not json",
    )


def test_invalid_utf8_is_replaced_not_fatal(tmp_path: Path) -> None:
    """One corrupt byte must not fail a 27,000-record bootstrap."""
    zip_path = write_zip(tmp_path / "all.zip", {"BAD-1.json": b'{"id": "\xff"}'})

    [record] = read_zip_records(zip_path, ecosystem="PyPI", run_id=None)

    assert "\ufffd" in record.payload


def test_non_json_entries_are_ignored(tmp_path: Path) -> None:
    """Only .json entries are OSV records."""
    zip_path = write_zip(tmp_path / "all.zip", {"README.txt": b"hello"})

    assert list(read_zip_records(zip_path, ecosystem="PyPI", run_id=None)) == []


def test_a_corrupt_zip_raises(tmp_path: Path) -> None:
    """A truncated download is a whole-run failure, not a per-record one."""
    zip_path = tmp_path / "all.zip"
    zip_path.write_bytes(b"PK\x03\x04 truncated")

    with pytest.raises(zipfile.BadZipFile):
        list(read_zip_records(zip_path, ecosystem="PyPI", run_id=None))

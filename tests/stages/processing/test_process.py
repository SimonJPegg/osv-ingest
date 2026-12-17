import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from messaging.messages import RawRecord
from stages.processing.ecosystems.pypi import pypi_spec
from stages.processing.exceptions import RecordIdMismatchError, RecordParseError
from stages.processing.process import ProcessorSpec, process, processed_key


def fixture(osv_id: str) -> str:
    """A real OSV record saved from the PyPI feed."""
    return (
        Path(__file__).parents[2] / "fixtures" / "osv" / f"{osv_id}.json"
    ).read_text()


def raw(payload: str, osv_id: str) -> RawRecord:
    """Wrap a payload the way the ingest job would."""
    return RawRecord(
        osv_id=osv_id,
        ecosystem="PyPI",
        fetched_at=datetime(2026, 12, 14, tzinfo=UTC),
        source="test",
        payload=payload,
    )


def minimal(**fields: Any) -> str:
    """The smallest valid OSV record, plus or minus fields."""
    return json.dumps({"id": "X-1", "modified": "2024-01-01T00:00:00Z"} | fields)


def test_the_django_advisory_maps_its_top_level_fields() -> None:
    """Every top-level field arrives typed, and the payload travels untouched."""
    payload = fixture("GHSA-2m34-jcjv-45xf")

    advisory = process(raw(payload, "GHSA-2m34-jcjv-45xf"), pypi_spec())

    assert advisory.osv_id == "GHSA-2m34-jcjv-45xf"
    assert (advisory.ecosystem, advisory.processor_version) == ("PyPI", 1)
    assert advisory.modified == datetime(2024, 9, 20, 15, 46, 33, 21684, tzinfo=UTC)
    assert advisory.published == datetime(2020, 6, 5, 16, 24, 28, tzinfo=UTC)
    assert (advisory.summary, advisory.schema_version) == ("XSS in Django", "1.9.0")
    assert advisory.details is not None
    assert advisory.details.startswith("An issue was discovered in Django")
    assert advisory.withdrawn is None
    assert advisory.payload == payload


def test_nanosecond_timestamps_are_truncated_to_microseconds() -> None:
    """The change feed's 9-digit fractions still parse; Python stops at 6."""
    advisory = process(raw(fixture("MAL-2026-21795"), "MAL-2026-21795"), pypi_spec())

    assert advisory.modified == datetime(2026, 12, 14, 6, 0, 14, 575075, tzinfo=UTC)
    assert advisory.schema_version == "1.9.3"


def test_withdrawn_records_are_kept_with_their_timestamp() -> None:
    """A retraction is information; matching will exclude it, not ingestion."""
    advisory = process(raw(fixture("PYSEC-2022-15"), "PYSEC-2022-15"), pypi_spec())

    assert advisory.withdrawn == datetime(2022, 2, 22, 16, 15, 7, tzinfo=UTC)
    assert advisory.summary is None


def test_optional_fields_may_all_be_absent() -> None:
    """Only id and modified are required by the OSV schema."""
    advisory = process(raw(minimal(), "X-1"), pypi_spec())

    assert (advisory.published, advisory.summary, advisory.details) == (
        None,
        None,
        None,
    )
    assert advisory.schema_version is None


def test_unknown_fields_are_ignored() -> None:
    """Fields we don't model yet (affected, aliases) or OSV adds later still parse."""
    payload = minimal(affected=[{"package": {}}], brand_new_field=True)

    assert process(raw(payload, "X-1"), pypi_spec()).osv_id == "X-1"


@pytest.mark.parametrize(
    "payload",
    [
        json.dumps({"modified": "2024-01-01T00:00:00Z"}),
        minimal(id=""),
        json.dumps({"id": "X-1"}),
        minimal(modified="2024-01-01T00:00:00"),
        minimal(modified="last tuesday"),
        minimal(published="soon"),
        "{not json",
        '["a", "list"]',
        "",
    ],
    ids=[
        "no-id",
        "empty-id",
        "no-modified",
        "naive-modified",
        "bad-modified",
        "bad-published",
        "bad-json",
        "not-an-object",
        "empty",
    ],
)
def test_unusable_payloads_raise_a_parse_error(payload: str) -> None:
    """Every way a record can be unusable becomes one specific, catchable error."""
    with pytest.raises(RecordParseError) as caught:
        process(raw(payload, "X-1"), pypi_spec())

    # The Pydantic detail stays on the cause, for the log line and later the issue.
    assert caught.value.__cause__ is not None


def test_a_payload_under_the_wrong_key_is_rejected() -> None:
    """The key came from the filename; storing under it would mis-file the record."""
    with pytest.raises(RecordIdMismatchError):
        process(raw(minimal(id="X-2"), "X-1"), pypi_spec())


def test_the_spec_stamps_ecosystem_and_version() -> None:
    """A bumped processor version is what makes a replay overwrite old output."""
    advisory = process(
        raw(minimal(), "X-1"), ProcessorSpec(ecosystem="PyPI", version=7)
    )

    assert advisory.processor_version == 7


def test_processed_keys_are_scoped_by_ecosystem() -> None:
    """PyPI's and Maven's views of one GHSA must not compact each other away."""
    advisory = process(raw(minimal(), "X-1"), pypi_spec())

    assert processed_key(advisory) == "PyPI/X-1"

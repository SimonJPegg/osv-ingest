import io
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import fastavro
import pytest
from pydantic import BaseModel, ValidationError

from osv_pipeline.messages import (
    DeadLetter,
    IngestIssue,
    ProcessedAdvisory,
    RawRecord,
)


def avsc(ref: str) -> dict[str, Any]:
    """Load a contract file the Pydantic models must mirror."""
    path = Path(__file__).parents[2] / "schemas" / f"{ref}.avsc"
    return json.loads(path.read_text())


def sample_raw(**overrides: Any) -> RawRecord:
    """A valid raw record, overriding only what a test cares about."""
    fields: dict[str, Any] = {
        "osv_id": "GHSA-2m34-jcjv-45xf",
        "ecosystem": "PyPI",
        "modified": datetime(2024, 9, 20, 15, 46, 33, 21684, tzinfo=UTC),
        "fetched_at": datetime(2026, 12, 14, 12, 0, tzinfo=UTC),
        "source": "pypi_all.zip",
        "ingest_run_id": 7,
        "payload": '{"id": "GHSA-2m34-jcjv-45xf"}',
    }
    return RawRecord(**(fields | overrides))


def sample_processed(**overrides: Any) -> ProcessedAdvisory:
    """A valid processed advisory, overriding only what a test cares about."""
    fields: dict[str, Any] = {
        "osv_id": "GHSA-2m34-jcjv-45xf",
        "ecosystem": "PyPI",
        "modified": datetime(2024, 9, 20, 15, 46, 33, 21684, tzinfo=UTC),
        "published": datetime(2020, 6, 5, 16, 24, 28, tzinfo=UTC),
        "withdrawn": None,
        "summary": "XSS in Django",
        "details": "An issue was discovered...",
        "schema_version": "1.9.0",
        "processor_version": 1,
        "payload": '{"id": "GHSA-2m34-jcjv-45xf"}',
    }
    return ProcessedAdvisory(**(fields | overrides))


def sample_dead_letter(**overrides: Any) -> DeadLetter:
    """A valid dead letter, overriding only what a test cares about."""
    fields: dict[str, Any] = {
        "stage": "pypi-processor",
        "error_type": "RecordParseError",
        "error_message": "payload is not a valid OSV record",
        "error_detail": "ValidationError: modified: Field required",
        "source_topic": "osv.raw.pypi",
        "source_partition": 1,
        "source_offset": 41,
        "original_key": b"BROKEN-1",
        "original_value": b"\x00\xff not even utf-8",
        "osv_id": "BROKEN-1",
        "ecosystem": "PyPI",
        "failed_at": datetime(2026, 12, 14, 13, 0, tzinfo=UTC),
    }
    return DeadLetter(**(fields | overrides))


def sample_issue(**overrides: Any) -> IngestIssue:
    """A valid ingest issue, overriding only what a test cares about."""
    fields: dict[str, Any] = {
        "osv_id": "GHSA-2m34-jcjv-45xf",
        "ecosystem": "PyPI",
        "stage": "pypi-processor",
        "reason": "schema_invalid",
        "detail": "/affected/0: Additional properties are not allowed",
        "occurred_at": datetime(2026, 12, 14, 13, 0, tzinfo=UTC),
        "ingest_run_id": 7,
    }
    return IngestIssue(**(fields | overrides))


def avro_round_trip(ref: str, message: BaseModel) -> dict[str, Any]:
    """Encode with the .avsc and decode again, as a consumer would."""
    schema = fastavro.parse_schema(avsc(ref))
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, schema, message.model_dump())
    buffer.seek(0)
    return fastavro.schemaless_reader(buffer, schema)  # type: ignore[return-value]


@pytest.mark.parametrize(
    ("ref", "model"),
    [
        ("raw_record/v1", RawRecord),
        ("processed_advisory/v1", ProcessedAdvisory),
        ("dead_letter/v1", DeadLetter),
        ("ingest_issue/v1", IngestIssue),
    ],
)
def test_model_and_avsc_declare_the_same_fields(
    ref: str, model: type[BaseModel]
) -> None:
    """A field added to one but not the other would be silently dropped."""
    avsc_fields = {field["name"] for field in avsc(ref)["fields"]}

    assert avsc_fields == set(model.model_fields)


@pytest.mark.parametrize(
    ("ref", "message"),
    [
        ("raw_record/v1", sample_raw()),
        ("raw_record/v1", sample_raw(modified=None, ingest_run_id=None)),
        ("processed_advisory/v1", sample_processed()),
        (
            "processed_advisory/v1",
            sample_processed(
                published=None, summary=None, details=None, schema_version=None
            ),
        ),
        (
            "processed_advisory/v1",
            sample_processed(withdrawn=datetime(2022, 2, 22, tzinfo=UTC)),
        ),
        ("ingest_issue/v1", sample_issue()),
        ("ingest_issue/v1", sample_issue(ingest_run_id=None)),
        ("dead_letter/v1", sample_dead_letter()),
        (
            "dead_letter/v1",
            sample_dead_letter(
                error_detail=None,
                original_key=None,
                original_value=None,
                osv_id=None,
                ecosystem=None,
            ),
        ),
    ],
    ids=[
        "raw",
        "raw-nulls",
        "processed",
        "processed-nulls",
        "processed-withdrawn",
        "issue",
        "issue-no-run",
        "dead-letter",
        "dead-letter-nulls",
    ],
)
def test_messages_survive_an_avro_round_trip(ref: str, message: BaseModel) -> None:
    """What a producer writes is exactly what a consumer reads back."""
    assert type(message).model_validate(avro_round_trip(ref, message)) == message


def test_naive_datetimes_are_rejected() -> None:
    """Avro timestamps are UTC instants; a naive one has no defined instant."""
    with pytest.raises(ValidationError):
        sample_raw(fetched_at=datetime(2026, 12, 14, 12, 0))


@pytest.mark.parametrize(
    "factory", [sample_raw, sample_processed, sample_issue, sample_dead_letter]
)
def test_unknown_fields_are_rejected(factory: Any) -> None:
    """A typo'd field name must fail rather than vanish on serialisation."""
    with pytest.raises(ValidationError):
        factory(osv_idd="typo")


@pytest.mark.parametrize(
    "factory", [sample_raw, sample_processed, sample_issue, sample_dead_letter]
)
def test_messages_are_immutable(factory: Any) -> None:
    """A message is a fact about what happened; it must not change afterwards."""
    message = factory()

    with pytest.raises(ValidationError):
        message.osv_id = "changed"

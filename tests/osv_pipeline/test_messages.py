import io
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import fastavro
import pytest
from pydantic import ValidationError

from osv_pipeline.messages import RawRecord


def raw_schema() -> dict[str, Any]:
    """Load the contract file the Pydantic model must mirror."""
    path = Path(__file__).parents[2] / "schemas" / "raw_record" / "v1.avsc"
    return json.loads(path.read_text())


def sample_record(**overrides: Any) -> RawRecord:
    """Build a valid record, overriding only what a test cares about."""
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


def avro_round_trip(record: RawRecord) -> dict[str, Any]:
    """Encode with the .avsc and decode again, as a consumer would."""
    schema = fastavro.parse_schema(raw_schema())
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, schema, record.model_dump())
    buffer.seek(0)
    return fastavro.schemaless_reader(buffer, schema)  # type: ignore[return-value]


def test_model_and_avsc_declare_the_same_fields() -> None:
    """A field added to one but not the other would be silently dropped."""
    avsc_fields = {field["name"] for field in raw_schema()["fields"]}

    assert avsc_fields == set(RawRecord.model_fields)


@pytest.mark.parametrize(
    "overrides",
    [{}, {"modified": None, "ingest_run_id": None}],
    ids=["all-fields", "nullable-fields-empty"],
)
def test_record_survives_an_avro_round_trip(overrides: dict[str, Any]) -> None:
    """What the producer writes is exactly what a consumer reads back."""
    record = sample_record(**overrides)

    assert RawRecord.model_validate(avro_round_trip(record)) == record


def test_naive_datetimes_are_rejected() -> None:
    """Avro timestamps are UTC instants; a naive one has no defined instant."""
    with pytest.raises(ValidationError):
        sample_record(fetched_at=datetime(2026, 12, 14, 12, 0))


def test_unknown_fields_are_rejected() -> None:
    """A typo'd field name must fail rather than vanish on serialisation."""
    with pytest.raises(ValidationError):
        sample_record(osv_idd="typo")


def test_records_are_immutable() -> None:
    """A message is a fact about what was fetched; it must not change after."""
    record = sample_record()

    with pytest.raises(ValidationError):
        record.osv_id = "changed"  # type: ignore[misc]

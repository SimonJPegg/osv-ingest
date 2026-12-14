import uuid
from datetime import UTC, datetime

import pytest
from confluent_kafka.schema_registry import Schema
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext

from ingestion.avro import avro_serialiser, load_schema, registry_client
from osv_pipeline.messages import RawRecord

pytestmark = pytest.mark.integration


def sample_record() -> RawRecord:
    """A record with every field set, including both timestamps."""
    return RawRecord(
        osv_id="GHSA-2m34-jcjv-45xf",
        ecosystem="PyPI",
        modified=datetime(2024, 9, 20, 15, 46, 33, 21684, tzinfo=UTC),
        fetched_at=datetime(2026, 12, 14, 12, 0, tzinfo=UTC),
        source="integration-test",
        ingest_run_id=1,
        payload='{"id": "GHSA-2m34-jcjv-45xf"}',
    )


def test_serialised_records_decode_back_through_the_registry() -> None:
    """Real framing: the magic byte and schema ID let a consumer decode the bytes."""
    registry = registry_client()
    schema = load_schema("raw_record/v1")
    topic = f"test-{uuid.uuid4().hex}"
    try:
        registry.register_schema(f"{topic}-value", Schema(schema, "AVRO"))
        encoded = avro_serialiser(registry, schema, topic)(sample_record())
        decoded = AvroDeserializer(registry)(
            encoded, SerializationContext(topic, MessageField.VALUE)
        )

        assert encoded[0] == 0  # Confluent wire format: magic byte, then schema ID
        assert RawRecord.model_validate(decoded) == sample_record()
    finally:
        registry.delete_subject(f"{topic}-value", permanent=False)
        registry.delete_subject(f"{topic}-value", permanent=True)


def test_producers_cannot_register_schemas_themselves() -> None:
    """With auto-registration off, an unprovisioned topic fails at serialise time."""
    registry = registry_client()
    topic = f"test-{uuid.uuid4().hex}"
    serialise = avro_serialiser(registry, load_schema("raw_record/v1"), topic)

    with pytest.raises(SchemaRegistryError):
        serialise(sample_record())


def test_the_raw_schema_registers_under_backward_transitive() -> None:
    """The live registry accepts our .avsc and records the compatibility level."""
    registry = registry_client()
    # A throwaway subject, so the test never touches the real ones.
    subject = f"test-{uuid.uuid4().hex}-value"
    try:
        registry.set_compatibility(subject_name=subject, level="BACKWARD_TRANSITIVE")
        schema_id = registry.register_schema(
            subject, Schema(load_schema("raw_record/v1"), "AVRO")
        )

        assert schema_id > 0
        assert registry.get_compatibility(subject) == "BACKWARD_TRANSITIVE"
    finally:
        registry.delete_subject(subject, permanent=False)
        registry.delete_subject(subject, permanent=True)

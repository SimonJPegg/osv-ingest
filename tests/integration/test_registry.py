import uuid
from collections.abc import Iterator
from datetime import UTC, datetime

import pytest
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError
from pydantic import BaseModel, ConfigDict

from ingestion.avro import (
    avro_deserialiser,
    avro_serialiser,
    load_schema,
    registry_client,
)
from osv_pipeline.messages import (
    DeadLetter,
    IngestIssue,
    ProcessedAdvisory,
    RawRecord,
)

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


def sample_processed() -> ProcessedAdvisory:
    """A processed advisory with its optional timestamps set."""
    return ProcessedAdvisory(
        osv_id="PYSEC-2022-15",
        ecosystem="PyPI",
        modified=datetime(2022, 1, 29, 16, 47, 14, 527876, tzinfo=UTC),
        published=datetime(2022, 1, 21, 11, 15, tzinfo=UTC),
        withdrawn=datetime(2022, 2, 22, 16, 15, 7, tzinfo=UTC),
        details="This CVE has been rejected as it was incorrectly assigned.",
        schema_version="1.7.3",
        processor_version=1,
        payload='{"id": "PYSEC-2022-15"}',
    )


def sample_dead_letter() -> DeadLetter:
    """A dead letter whose original value is not valid UTF-8, nor valid Avro."""
    return DeadLetter(
        stage="pypi-processor",
        error_type="MessageDeserialisationError",
        error_message="message could not be deserialised",
        error_detail="SerializationError: unknown magic byte",
        source_topic="osv.raw.pypi",
        source_partition=0,
        source_offset=3,
        original_value=b"\x00\xffjunk",
        ecosystem="PyPI",
        failed_at=datetime(2026, 12, 14, 13, 0, tzinfo=UTC),
    )


def sample_issue() -> IngestIssue:
    """An issue with its optional run ID set."""
    return IngestIssue(
        osv_id="GHSA-2m34-jcjv-45xf",
        ecosystem="PyPI",
        stage="pypi-processor",
        reason="schema_invalid",
        detail="/: Additional properties are not allowed ('bogus' was unexpected)",
        occurred_at=datetime(2026, 12, 14, 13, 0, tzinfo=UTC),
        ingest_run_id=1,
    )


class ThrowawayTopic(BaseModel):
    """A live registry client and a topic name no real subject uses."""

    # SchemaRegistryClient isn't a Pydantic type; it's checked with isinstance.
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    registry: SchemaRegistryClient
    topic: str

    @property
    def subject(self) -> str:
        """The value subject a test registers under."""
        return f"{self.topic}-value"


@pytest.fixture
def throwaway_topic() -> Iterator[ThrowawayTopic]:
    """A uniquely named subject, deleted afterwards, so real ones are untouched."""
    scratch = ThrowawayTopic(
        registry=registry_client(), topic=f"test-{uuid.uuid4().hex}"
    )
    yield scratch
    try:
        scratch.registry.delete_subject(scratch.subject, permanent=False)
        scratch.registry.delete_subject(scratch.subject, permanent=True)
    except SchemaRegistryError:
        pass  # nothing was registered, e.g. the auto-registration test


@pytest.mark.parametrize(
    ("ref", "message"),
    [
        ("raw_record/v1", sample_record()),
        ("processed_advisory/v1", sample_processed()),
        ("ingest_issue/v1", sample_issue()),
        ("dead_letter/v1", sample_dead_letter()),
    ],
    ids=["raw", "processed", "issue", "dead-letter"],
)
def test_messages_decode_back_through_the_registry(
    throwaway_topic: ThrowawayTopic, ref: str, message: BaseModel
) -> None:
    """Real framing: the magic byte and schema ID let a consumer decode the bytes."""
    registry, topic = throwaway_topic.registry, throwaway_topic.topic
    schema = load_schema(ref)
    registry.register_schema(throwaway_topic.subject, Schema(schema, "AVRO"))

    encoded = avro_serialiser(registry, schema, topic)(message)
    decoded = avro_deserialiser(registry, type(message), topic)(encoded)

    assert encoded[0] == 0  # Confluent wire format: magic byte, then schema ID
    assert decoded == message


def test_producers_cannot_register_schemas_themselves(
    throwaway_topic: ThrowawayTopic,
) -> None:
    """With auto-registration off, an unprovisioned topic fails at serialise time."""
    serialise = avro_serialiser(
        throwaway_topic.registry, load_schema("raw_record/v1"), throwaway_topic.topic
    )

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

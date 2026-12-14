from collections.abc import Callable
from pathlib import Path

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    SerializationError,
)
from django.conf import settings
from pydantic import BaseModel

from ingestion.exceptions import (
    MessageDeserialisationError,
    MessageSerialisationError,
    SchemaNotFoundError,
)

type Serialise = Callable[[BaseModel], bytes]


def load_schema(ref: str) -> str:
    """Read a contract file such as raw_record/v1 from the schemas directory."""
    path = Path(settings.AVRO_SCHEMAS_DIR) / f"{ref}.avsc"
    try:
        return path.read_text()
    except FileNotFoundError as exc:
        raise SchemaNotFoundError() from exc


def registry_client() -> SchemaRegistryClient:
    """Connect to the Schema Registry named in settings."""
    return SchemaRegistryClient({"url": settings.SCHEMA_REGISTRY_URL})


def avro_serialiser(
    client: SchemaRegistryClient, schema_str: str, topic: str
) -> Serialise:
    """Encode Pydantic messages as registry-framed Avro for one topic's values."""
    # No auto-registration: schemas change through ensure_topics, never by a producer.
    serializer = AvroSerializer(
        client, schema_str, conf={"auto.register.schemas": False}
    )
    context = SerializationContext(topic, MessageField.VALUE)

    def serialise(message: BaseModel) -> bytes:
        try:
            encoded = serializer(message.model_dump(), context)
        # SerializationError: confluent's own. ValueError/TypeError: fastavro
        # rejecting a value against the schema. Registry outages are none of these.
        except (SerializationError, ValueError, TypeError) as exc:
            raise MessageSerialisationError() from exc
        if encoded is None:
            raise MessageSerialisationError()
        return encoded

    return serialise


def avro_deserialiser[M: BaseModel](
    client: SchemaRegistryClient, model: type[M], topic: str
) -> Callable[[bytes | None], M]:
    """Decode registry-framed Avro into a model, using the writer's schema by ID."""
    deserializer = AvroDeserializer(client)
    context = SerializationContext(topic, MessageField.VALUE)

    def deserialise(data: bytes | None) -> M:
        try:
            return model.model_validate(deserializer(data, context))
        # SerializationError: bad framing. EOFError/ValueError: fastavro body errors,
        # which confluent doesn't wrap. ValidationError is a ValueError. Registry
        # outages are none of these, so they still crash the stage and get retried.
        except (SerializationError, EOFError, ValueError) as exc:
            raise MessageDeserialisationError() from exc

    return deserialise

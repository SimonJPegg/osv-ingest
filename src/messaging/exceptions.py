# Each message lives in its class (ruff TRY003), so an error reads the same
# everywhere it is raised and raise sites stay `raise SomeError() from exc`.

from osv_errors import InfrastructureError, RecordError, StateError


class PublishIncompleteError(InfrastructureError):
    """Kafka did not confirm delivery of every record, so the run cannot succeed."""

    def __init__(self) -> None:
        super().__init__("not every record was confirmed by Kafka")


class MessageSerialisationError(RecordError):
    """A message could not be encoded as Avro against its topic's schema."""

    def __init__(self) -> None:
        super().__init__("message could not be serialised")


class SchemaNotFoundError(StateError):
    """A schema reference has no matching .avsc file."""

    def __init__(self) -> None:
        super().__init__("no .avsc file for that schema reference")


class MessageDeserialisationError(RecordError):
    """A Kafka message's bytes could not be decoded into the expected model."""

    def __init__(self) -> None:
        super().__init__("message could not be deserialised")


class MissingMessagePositionError(InfrastructureError):
    """A consumed message lacked a topic, partition or offset, so can't be committed."""

    def __init__(self) -> None:
        super().__init__("message has no topic, partition or offset")

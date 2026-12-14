# Each message lives in its class (ruff TRY003), so an error reads the same
# everywhere it is raised and raise sites stay `raise SomeError() from exc`.


class BaselineExistsError(Exception):
    """A local-zip bootstrap was asked for an ecosystem that already has a baseline."""

    def __init__(self) -> None:
        super().__init__(
            "refusing to bootstrap from a zip: ecosystem already has a baseline"
        )


class PublishIncompleteError(Exception):
    """Kafka did not confirm delivery of every record, so the run cannot succeed."""

    def __init__(self) -> None:
        super().__init__("not every record was confirmed by Kafka")


class MessageSerialisationError(Exception):
    """A message could not be encoded as Avro against its topic's schema."""

    def __init__(self) -> None:
        super().__init__("message could not be serialised")


class SchemaNotFoundError(Exception):
    """A schema reference has no matching .avsc file."""

    def __init__(self) -> None:
        super().__init__("no .avsc file for that schema reference")


class MessageDeserialisationError(Exception):
    """A Kafka message's bytes could not be decoded into the expected model."""

    def __init__(self) -> None:
        super().__init__("message could not be deserialised")


class MissingMessagePositionError(Exception):
    """A consumed message lacked a topic, partition or offset, so can't be committed."""

    def __init__(self) -> None:
        super().__init__("message has no topic, partition or offset")

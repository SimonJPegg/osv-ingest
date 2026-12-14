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
    """The Avro serialiser produced no bytes for a message."""

    def __init__(self) -> None:
        super().__init__("serialiser produced no bytes")


class SchemaNotFoundError(Exception):
    """A schema reference has no matching .avsc file."""

    def __init__(self) -> None:
        super().__init__("no .avsc file for that schema reference")

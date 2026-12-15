from collections.abc import Callable, Sequence
from typing import Literal, Protocol

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicPartition,
)
from django.conf import settings
from pydantic import BaseModel, ConfigDict

from ingestion.exceptions import MissingMessagePositionError

type DeliveryCallback = Callable[[KafkaError | None, Message], None]


class MessagePosition(BaseModel):
    """Exactly where a message sits: the coordinates a dead letter records."""

    model_config = ConfigDict(frozen=True)

    topic: str
    partition: int
    offset: int

    @property
    def label(self) -> str:
        """Human-readable form for logs and fallback keys, e.g. osv.raw.pypi[1]@41."""
        return f"{self.topic}[{self.partition}]@{self.offset}"


def message_position(message: Message) -> MessagePosition:
    """Read a message's position; every message a consumer hands back has one."""
    topic, partition, offset = message.topic(), message.partition(), message.offset()
    if topic is None or partition is None or offset is None:
        raise MissingMessagePositionError()
    return MessagePosition(topic=topic, partition=partition, offset=offset)


def raise_on_error(messages: Sequence[Message]) -> None:
    """A message carrying a broker error (e.g. lost access) is fatal for the stage."""
    for message in messages:
        if (error := message.error()) is not None:
            raise KafkaException(error)


class ProducerLike(Protocol):
    """The slice of confluent's Producer we use, so tests can pass a fake."""

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: str | None = None,
        *,
        on_delivery: DeliveryCallback | None = None,
    ) -> None: ...

    def poll(self, timeout: float = -1) -> int: ...

    def flush(self, timeout: float = -1) -> int: ...


class ConsumerLike(Protocol):
    """The slice of confluent's Consumer the processing loops use."""

    def consume(self, num_messages: int = 1, timeout: float = -1) -> list[Message]: ...

    # No offsets argument: commit what consume() has handed back so far.
    def commit(self, *, asynchronous: Literal[False]) -> list[TopicPartition]: ...


class TopicSpec(BaseModel):
    """Desired state of one topic and the schema its values must follow."""

    model_config = ConfigDict(frozen=True)

    name: str
    partitions: int = 3
    config: dict[str, str]
    # Path under schemas/ without the extension, e.g. "raw_record/v1".
    value_schema: str | None = None


def raw_topic(ecosystem: str) -> str:
    """Name the raw topic for one ecosystem's ingest job."""
    return f"osv.raw.{ecosystem.lower()}"


def processed_topic() -> str:
    """The one topic every ecosystem's processor writes to."""
    return "osv.processed"


def issues_topic() -> str:
    """Where stages note records that went through with a caveat."""
    return "osv.issues"


def dlq_topic() -> str:
    """The one dead-letter topic: messages any stage could not handle at all."""
    return "osv.dlq"


def value_subject(topic: str) -> str:
    """Registry subject for a topic's values (Confluent's TopicNameStrategy)."""
    return f"{topic}-value"


def topic_specs() -> tuple[TopicSpec, ...]:
    """Every topic the pipeline needs; schemas are added as each stage is built."""
    compact = {"cleanup.policy": "compact"}
    # Postgres keeps issues and dead letters permanently (Task 4); Kafka only needs
    # to outlast a sink outage. Not compacted: every failure is kept, not the last.
    fourteen_days_ms = str(14 * 24 * 60 * 60 * 1000)
    thirty_days_ms = str(30 * 24 * 60 * 60 * 1000)
    return (
        TopicSpec(name=raw_topic("PyPI"), config=compact, value_schema="raw_record/v1"),
        TopicSpec(
            name=processed_topic(),
            config=compact,
            value_schema="processed_advisory/v1",
        ),
        TopicSpec(
            name=issues_topic(),
            config={"cleanup.policy": "delete", "retention.ms": fourteen_days_ms},
            value_schema="ingest_issue/v1",
        ),
        TopicSpec(
            name=dlq_topic(),
            config={"cleanup.policy": "delete", "retention.ms": thirty_days_ms},
            value_schema="dead_letter/v1",
        ),
    )


def make_producer(client_id: str) -> Producer:
    """Build a producer whose broker-side dedup covers its own network retries."""
    return Producer(
        {
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
            # Implies acks=all. Not transactions: dedup within one producer session.
            "enable.idempotence": True,
            "client.id": client_id,
        }
    )


def make_consumer(group_id: str) -> Consumer:
    """Build a consumer that commits only when told to, from the start on first run."""
    return Consumer(
        {
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
            # The group's committed offsets live in Kafka; a restart resumes there.
            "group.id": group_id,
            # We commit after the producer flush, never on a timer.
            "enable.auto.commit": False,
            # The default, but we rely on it: each message consume() returns has
            # its offset+1 stored, and a bare commit() commits those stored offsets.
            "enable.auto.offset.store": True,
            # A new group (or a reset one) reads the topic from the beginning.
            "auto.offset.reset": "earliest",
            "client.id": group_id,
        }
    )

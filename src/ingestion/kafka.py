from collections.abc import Callable
from typing import Protocol

from confluent_kafka import KafkaError, Message, Producer
from django.conf import settings
from pydantic import BaseModel, ConfigDict

type DeliveryCallback = Callable[[KafkaError | None, Message], None]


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


def value_subject(topic: str) -> str:
    """Registry subject for a topic's values (Confluent's TopicNameStrategy)."""
    return f"{topic}-value"


def topic_specs() -> tuple[TopicSpec, ...]:
    """Every topic the pipeline needs; schemas are added as each stage is built."""
    compact = {"cleanup.policy": "compact"}
    # Postgres keeps issues permanently; Kafka only needs to outlast a sink outage.
    fourteen_days_ms = str(14 * 24 * 60 * 60 * 1000)
    return (
        TopicSpec(name=raw_topic("PyPI"), config=compact, value_schema="raw_record/v1"),
        TopicSpec(name="osv.processed", config=compact),
        TopicSpec(
            name="osv.issues",
            config={"cleanup.policy": "delete", "retention.ms": fourteen_days_ms},
        ),
    )


def make_producer() -> Producer:
    """Build a producer whose broker-side dedup covers its own network retries."""
    return Producer(
        {
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
            # Implies acks=all. Not transactions: dedup within one producer session.
            "enable.idempotence": True,
            "client.id": "osv-ingest",
        }
    )

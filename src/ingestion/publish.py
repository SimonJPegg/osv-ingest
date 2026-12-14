from collections import Counter
from collections.abc import Callable, Iterable
from datetime import datetime

from confluent_kafka import KafkaError, Message
from pydantic import AwareDatetime, BaseModel, ConfigDict

from ingestion.kafka import DeliveryCallback, ProducerLike
from osv_pipeline.messages import RawRecord


class Outbound(BaseModel):
    """One encoded message and where it goes; a batch may span several topics."""

    model_config = ConfigDict(frozen=True)

    topic: str
    key: str
    value: bytes


class DeliveryReport(BaseModel):
    """What Kafka confirmed for a batch of already-encoded messages."""

    model_config = ConfigDict(frozen=True)

    published: int
    failed: int
    undelivered: int
    first_error: str = ""

    @property
    def complete(self) -> bool:
        """Every message was confirmed, so the input offsets may be committed."""
        return self.failed == 0 and self.undelivered == 0


class DeliveryTracker(BaseModel):
    """A delivery callback for one batch, and how to read back what it saw."""

    model_config = ConfigDict(frozen=True)

    on_delivery: DeliveryCallback
    # Takes flush()'s count of still-queued messages, which callbacks never see.
    report: Callable[[int], DeliveryReport]


class PublishOutcome(BaseModel):
    """What Kafka confirmed for one batch of records; decides whether a run succeeds."""

    model_config = ConfigDict(frozen=True)

    fetched: int
    published: int
    failed: int
    undelivered: int
    newest_modified: AwareDatetime | None
    first_error: str = ""

    @property
    def complete(self) -> bool:
        """Every record fetched was confirmed written; only then may the cursor move."""
        return self.failed == 0 and self.undelivered == 0


def delivery_tracker() -> DeliveryTracker:
    """Collect delivery reports, which librdkafka hands back on poll/flush."""
    # The callback must mutate something; these two stay private to the closures.
    counts: Counter[str] = Counter()
    errors: list[str] = []

    def on_delivery(error: KafkaError | None, _message: Message) -> None:
        if error is None:
            counts["delivered"] += 1
            return
        counts["failed"] += 1
        errors.append(str(error))

    def report(undelivered: int) -> DeliveryReport:
        return DeliveryReport(
            published=counts["delivered"],
            failed=counts["failed"],
            undelivered=undelivered,
            first_error=errors[0] if errors else "",
        )

    return DeliveryTracker(on_delivery=on_delivery, report=report)


def _produce(
    producer: ProducerLike,
    topic: str,
    key: str,
    value: bytes,
    on_delivery: DeliveryCallback,
) -> None:
    """Queue one message, waiting once for space if the local queue is full."""
    try:
        producer.produce(topic, value=value, key=key, on_delivery=on_delivery)
    except BufferError:
        producer.poll(1.0)
        producer.produce(topic, value=value, key=key, on_delivery=on_delivery)
    # Serve delivery callbacks as we go rather than all at flush time.
    producer.poll(0)


def _newer(current: datetime | None, candidate: datetime | None) -> datetime | None:
    """Keep the later of two optional timestamps."""
    if current is None or candidate is None:
        return current or candidate
    return max(current, candidate)


def publish_records(
    records: Iterable[RawRecord],
    *,
    producer: ProducerLike,
    topic: str,
    serialise: Callable[[RawRecord], bytes],
    flush_timeout: float = 30.0,
) -> PublishOutcome:
    """Publish keyed by OSV ID, then flush and report what Kafka confirmed."""
    tracker = delivery_tracker()
    fetched, newest = 0, None
    for record in records:
        _produce(producer, topic, record.osv_id, serialise(record), tracker.on_delivery)
        fetched, newest = fetched + 1, _newer(newest, record.modified)
    report = tracker.report(producer.flush(flush_timeout))
    return PublishOutcome(
        fetched=fetched, newest_modified=newest, **report.model_dump()
    )


def send_and_flush(
    messages: Iterable[Outbound],
    *,
    producer: ProducerLike,
    flush_timeout: float = 30.0,
) -> DeliveryReport:
    """Produce every message, block until flushed once, and report delivery."""
    tracker = delivery_tracker()
    for message in messages:
        _produce(
            producer, message.topic, message.key, message.value, tracker.on_delivery
        )
    return tracker.report(producer.flush(flush_timeout))

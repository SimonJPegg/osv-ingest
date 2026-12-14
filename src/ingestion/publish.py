from collections import Counter
from collections.abc import Callable, Iterable
from datetime import datetime

from confluent_kafka import KafkaError, Message
from pydantic import AwareDatetime, BaseModel, ConfigDict

from ingestion.kafka import DeliveryCallback, ProducerLike
from osv_pipeline.messages import RawRecord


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


def _delivery_tracker() -> tuple[DeliveryCallback, Counter[str], list[str]]:
    """Collect delivery reports, which librdkafka hands back on poll/flush."""
    counts: Counter[str] = Counter()
    errors: list[str] = []

    def on_delivery(error: KafkaError | None, _message: Message) -> None:
        if error is None:
            counts["delivered"] += 1
            return
        counts["failed"] += 1
        errors.append(str(error))

    return on_delivery, counts, errors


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
    on_delivery, counts, errors = _delivery_tracker()
    fetched, newest = 0, None
    for record in records:
        _produce(producer, topic, record.osv_id, serialise(record), on_delivery)
        fetched, newest = fetched + 1, _newer(newest, record.modified)
    undelivered = producer.flush(flush_timeout)
    return PublishOutcome(
        fetched=fetched,
        published=counts["delivered"],
        failed=counts["failed"],
        undelivered=undelivered,
        newest_modified=newest,
        first_error=errors[0] if errors else "",
    )

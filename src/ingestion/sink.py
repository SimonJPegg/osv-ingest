from collections import Counter
from collections.abc import Callable

from confluent_kafka import Message
from django.db import DataError, IntegrityError, transaction
from loguru import logger
from pydantic import BaseModel, ConfigDict

from advisories.services import StoreResult, store_advisory
from ingestion.dlq import dead_letter, to_dlq
from ingestion.exceptions import MessageDeserialisationError, PublishIncompleteError
from ingestion.kafka import ConsumerLike, ProducerLike, raise_on_error
from ingestion.publish import send_and_flush
from osv_pipeline.messages import DeadLetter, ProcessedAdvisory


class SinkCodecs(BaseModel):
    """How the sink reads processed messages and encodes dead letters."""

    model_config = ConfigDict(frozen=True)

    read_processed: Callable[[bytes | None], ProcessedAdvisory]
    write_dead_letter: Callable[[DeadLetter], bytes]


class SinkOutcome(BaseModel):
    """Counts for one stored batch, for logging now and SinkBatch rows in Task 4."""

    model_config = ConfigDict(frozen=True)

    consumed: int
    created: int
    updated: int
    unchanged: int
    stale: int
    dead_lettered: int


def sink_stage() -> str:
    """Stage name on dead letters; also the consumer group's suffix."""
    return "postgres-sink"


def sink_group() -> str:
    """Consumer group for the Postgres sink; resetting it rebuilds the tables."""
    return f"osv-{sink_stage()}"


def _store(message: Message, codecs: SinkCodecs) -> StoreResult | DeadLetter:
    """Store one processed message, or describe why it couldn't be stored."""
    try:
        advisory = codecs.read_processed(message.value())
    except MessageDeserialisationError as exc:
        return dead_letter(message, exc, stage=sink_stage(), ecosystem=None)
    # Data and integrity errors are this record's fault; anything else (a lost
    # connection) is the database's, so it propagates and the batch is retried.
    try:
        return store_advisory(advisory)
    except (DataError, IntegrityError) as exc:
        return dead_letter(
            message,
            exc,
            stage=sink_stage(),
            ecosystem=advisory.ecosystem,
            osv_id=advisory.osv_id,
        )


def _outcome(results: list[StoreResult | DeadLetter]) -> SinkOutcome:
    """Tally a batch's results."""
    counts = Counter(
        r if isinstance(r, StoreResult) else "dead_lettered" for r in results
    )
    return SinkOutcome(
        consumed=len(results),
        created=counts[StoreResult.CREATED],
        updated=counts[StoreResult.UPDATED],
        unchanged=counts[StoreResult.UNCHANGED],
        stale=counts[StoreResult.STALE],
        dead_lettered=counts["dead_lettered"],
    )


def sink_batch(
    messages: list[Message],
    *,
    consumer: ConsumerLike,
    producer: ProducerLike,
    codecs: SinkCodecs,
) -> SinkOutcome:
    """DB commit, then dead-letter flush, then Kafka commit; a crash replays."""
    raise_on_error(messages)
    # One transaction per batch: 500 messages, one COMMIT. Each store is a
    # savepoint inside it, so a bad row rolls back without taking the batch.
    with transaction.atomic():
        results = [_store(message, codecs) for message in messages]
    letters = [r for r in results if isinstance(r, DeadLetter)]
    report = send_and_flush(
        [to_dlq(letter, codecs.write_dead_letter) for letter in letters],
        producer=producer,
    )
    if not report.complete:
        logger.error("dead letters not confirmed, not committing: {}", report)
        raise PublishIncompleteError()
    consumer.commit(asynchronous=False)
    outcome = _outcome(results)
    logger.info("sink batch: {}", outcome)
    return outcome

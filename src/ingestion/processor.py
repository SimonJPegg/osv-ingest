from collections import Counter
from collections.abc import Callable, Sequence

from confluent_kafka import KafkaException, Message
from loguru import logger
from pydantic import BaseModel, ConfigDict

from ingestion.dlq import dead_letter, dead_letter_key
from ingestion.exceptions import (
    MessageDeserialisationError,
    MessageSerialisationError,
    PublishIncompleteError,
)
from ingestion.kafka import (
    ConsumerLike,
    ProducerLike,
    dlq_topic,
    message_position,
    processed_topic,
)
from ingestion.publish import Outbound, send_and_flush
from osv_pipeline.exceptions import RecordIdMismatchError, RecordParseError
from osv_pipeline.messages import DeadLetter, ProcessedAdvisory, RawRecord
from osv_pipeline.process import ProcessorSpec, process, processed_key


class ProcessorCodecs(BaseModel):
    """How the processor reads raw messages and encodes its two kinds of output."""

    model_config = ConfigDict(frozen=True)

    read_raw: Callable[[bytes | None], RawRecord]
    write_processed: Callable[[ProcessedAdvisory], bytes]
    write_dead_letter: Callable[[DeadLetter], bytes]


class BatchOutcome(BaseModel):
    """Counts for one processed batch, for logging now and metrics later."""

    model_config = ConfigDict(frozen=True)

    consumed: int
    processed: int
    dead_lettered: int


def _raise_on_error(messages: Sequence[Message]) -> None:
    """A message carrying a broker error (e.g. lost access) is fatal for the stage."""
    for message in messages:
        if (error := message.error()) is not None:
            raise KafkaException(error)


def processor_stage(spec: ProcessorSpec) -> str:
    """Stage name recorded on dead letters, e.g. pypi-processor."""
    return f"{spec.ecosystem.lower()}-processor"


def _processed(
    message: Message, codecs: ProcessorCodecs, spec: ProcessorSpec
) -> Outbound:
    """Process and encode one raw message for osv.processed; raises if it can't."""
    advisory = process(codecs.read_raw(message.value()), spec)
    return Outbound(
        topic=processed_topic(),
        key=processed_key(advisory),
        value=codecs.write_processed(advisory),
    )


def _dead_lettered(
    message: Message, error: Exception, codecs: ProcessorCodecs, spec: ProcessorSpec
) -> Outbound:
    """Encode a failed message for osv.dlq; failing here crashes, never loses it."""
    letter = dead_letter(
        message, error, stage=processor_stage(spec), ecosystem=spec.ecosystem
    )
    logger.warning(
        "dead-lettering {} at {}: {} ({})",
        letter.osv_id,
        message_position(message).label,
        letter.error_message,
        letter.error_detail,
    )
    return Outbound(
        topic=dlq_topic(),
        key=dead_letter_key(letter),
        value=codecs.write_dead_letter(letter),
    )


def route(
    message: Message, *, codecs: ProcessorCodecs, spec: ProcessorSpec
) -> Outbound:
    """Send each raw message somewhere: osv.processed if possible, else osv.dlq."""
    # Every failure this record alone causes is dead-lettered, so one bad record
    # can't block its partition. Infrastructure failures still propagate.
    try:
        return _processed(message, codecs, spec)
    except (
        MessageDeserialisationError,
        RecordParseError,
        RecordIdMismatchError,
        MessageSerialisationError,
    ) as exc:
        return _dead_lettered(message, exc, codecs, spec)


def process_batch(
    messages: list[Message],
    *,
    consumer: ConsumerLike,
    producer: ProducerLike,
    codecs: ProcessorCodecs,
    spec: ProcessorSpec,
) -> BatchOutcome:
    """Route, publish, flush, then commit. A crash before the commit replays it."""
    _raise_on_error(messages)
    outbound = [route(m, codecs=codecs, spec=spec) for m in messages]
    report = send_and_flush(outbound, producer=producer)
    # Commit only when every message is confirmed on osv.processed or osv.dlq.
    if not report.complete:
        logger.error("batch not confirmed, not committing: {}", report)
        raise PublishIncompleteError()
    # Synchronous: if the commit fails we raise, and the restart replays the batch.
    consumer.commit(asynchronous=False)
    topics = Counter(o.topic for o in outbound)
    outcome = BatchOutcome(
        consumed=len(messages),
        processed=topics[processed_topic()],
        dead_lettered=topics[dlq_topic()],
    )
    logger.info("{} batch: {}", spec.ecosystem, outcome)
    return outcome

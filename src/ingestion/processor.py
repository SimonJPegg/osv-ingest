from collections import Counter
from collections.abc import Callable

from confluent_kafka import Message
from loguru import logger
from pydantic import BaseModel, ConfigDict

from ingestion.dlq import dead_letter, to_dlq
from ingestion.exceptions import (
    MessageDeserialisationError,
    MessageSerialisationError,
    PublishIncompleteError,
)
from ingestion.issues import new_issue, to_issues_topic
from ingestion.kafka import (
    ConsumerLike,
    ProducerLike,
    dlq_topic,
    issues_topic,
    processed_topic,
    raise_on_error,
)
from ingestion.publish import Outbound, send_and_flush
from osv_pipeline.exceptions import RecordIdMismatchError, RecordParseError
from osv_pipeline.messages import DeadLetter, IngestIssue, ProcessedAdvisory, RawRecord
from osv_pipeline.process import ProcessorSpec, process, processed_key
from osv_pipeline.schema_validation import SchemaFinding


class ProcessorCodecs(BaseModel):
    """How the processor reads raw messages, checks them, and encodes its outputs."""

    model_config = ConfigDict(frozen=True)

    read_raw: Callable[[bytes | None], RawRecord]
    # Findings never reject a record; they become issues beside it.
    check_schema: Callable[[str], tuple[SchemaFinding, ...]]
    write_processed: Callable[[ProcessedAdvisory], bytes]
    write_issue: Callable[[IngestIssue], bytes]
    write_dead_letter: Callable[[DeadLetter], bytes]


class BatchOutcome(BaseModel):
    """Counts for one processed batch, for logging now and metrics later."""

    model_config = ConfigDict(frozen=True)

    consumed: int
    processed: int
    issues: int
    dead_lettered: int


def processor_stage(spec: ProcessorSpec) -> str:
    """Stage name recorded on dead letters, e.g. pypi-processor."""
    return f"{spec.ecosystem.lower()}-processor"


def _findings(
    raw: RawRecord, codecs: ProcessorCodecs, spec: ProcessorSpec
) -> tuple[SchemaFinding, ...]:
    """Schema findings first, then this ecosystem's own checks, in a fixed order."""
    own = (finding for check in spec.checks for finding in check(raw.payload))
    return (*codecs.check_schema(raw.payload), *own)


def _issues(
    raw: RawRecord, codecs: ProcessorCodecs, spec: ProcessorSpec
) -> tuple[Outbound, ...]:
    """One osv.issues message per finding on a record that went through."""
    stage = processor_stage(spec)
    return tuple(
        to_issues_topic(new_issue(finding, raw, stage=stage), codecs.write_issue)
        for finding in _findings(raw, codecs, spec)
    )


def _processed(
    message: Message, codecs: ProcessorCodecs, spec: ProcessorSpec
) -> tuple[Outbound, ...]:
    """Process one raw message into its advisory plus any issues; raises if it can't."""
    raw = codecs.read_raw(message.value())
    advisory = process(raw, spec)
    advisory_out = Outbound(
        topic=processed_topic(),
        key=processed_key(advisory),
        value=codecs.write_processed(advisory),
    )
    # After process(): issues only describe records that went through.
    return (advisory_out, *_issues(raw, codecs, spec))


def _dead_lettered(
    message: Message, error: Exception, codecs: ProcessorCodecs, spec: ProcessorSpec
) -> Outbound:
    """Dead-letter a raw message this processor couldn't handle."""
    letter = dead_letter(
        message, error, stage=processor_stage(spec), ecosystem=spec.ecosystem
    )
    return to_dlq(letter, codecs.write_dead_letter)


def route(
    message: Message, *, codecs: ProcessorCodecs, spec: ProcessorSpec
) -> tuple[Outbound, ...]:
    """Send a raw message to osv.processed and osv.issues if possible, else osv.dlq."""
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
        return (_dead_lettered(message, exc, codecs, spec),)


def process_batch(
    messages: list[Message],
    *,
    consumer: ConsumerLike,
    producer: ProducerLike,
    codecs: ProcessorCodecs,
    spec: ProcessorSpec,
) -> BatchOutcome:
    """Route, publish, flush, then commit. A crash before the commit replays it."""
    raise_on_error(messages)
    outbound = [out for m in messages for out in route(m, codecs=codecs, spec=spec)]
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
        issues=topics[issues_topic()],
        dead_lettered=topics[dlq_topic()],
    )
    logger.info("{} batch: {}", spec.ecosystem, outcome)
    return outcome

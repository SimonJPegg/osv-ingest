from collections.abc import Callable
from datetime import UTC, datetime

from confluent_kafka import Message
from loguru import logger

from ingestion.kafka import MessagePosition, dlq_topic, message_position
from ingestion.publish import Outbound
from osv_pipeline.messages import DeadLetter


def decoded_key(message: Message) -> str | None:
    """The message key as text, e.g. an OSV ID or PyPI/<osv_id>."""
    key = message.key()
    return None if key is None else key.decode("utf-8", errors="replace")


def _encodable(text: str | None) -> str | None:
    """Text Avro can always encode: lone surrogates can't be UTF-8, so they become ?."""
    # A dead letter that can't be encoded would crash the stage on every replay.
    return None if text is None else text.encode("utf-8", "replace").decode("utf-8")


def dead_letter(
    message: Message,
    error: Exception,
    *,
    stage: str,
    ecosystem: str | None,
    osv_id: str | None = None,
) -> DeadLetter:
    """Capture a failed message verbatim, with what went wrong and where."""
    position = message_position(message)
    cause = error.__cause__
    detail = None if cause is None else f"{type(cause).__name__}: {cause}"
    return DeadLetter(
        stage=stage,
        error_type=type(error).__name__,
        error_message=_encodable(str(error)) or "",
        error_detail=_encodable(detail),
        source_topic=position.topic,
        source_partition=position.partition,
        source_offset=position.offset,
        original_key=message.key(),
        original_value=message.value(),
        # Raw-topic keys are OSV IDs; stages with other keys pass the ID if known.
        osv_id=_encodable(osv_id or decoded_key(message)),
        ecosystem=ecosystem,
        failed_at=datetime.now(UTC),
    )


def letter_position(letter: DeadLetter) -> MessagePosition:
    """Where the failed message came from, as a position again."""
    return MessagePosition(
        topic=letter.source_topic,
        partition=letter.source_partition,
        offset=letter.source_offset,
    )


def dead_letter_key(letter: DeadLetter) -> str:
    """Key by OSV ID, so one record's failures stay in order on one partition."""
    return letter.osv_id or letter_position(letter).label


def to_dlq(letter: DeadLetter, encode: Callable[[DeadLetter], bytes]) -> Outbound:
    """Log and encode a dead letter; failing here crashes rather than lose it."""
    logger.warning(
        "dead-lettering {} at {} in {}: {} ({})",
        letter.osv_id,
        letter_position(letter).label,
        letter.stage,
        letter.error_message,
        letter.error_detail,
    )
    return Outbound(
        topic=dlq_topic(), key=dead_letter_key(letter), value=encode(letter)
    )

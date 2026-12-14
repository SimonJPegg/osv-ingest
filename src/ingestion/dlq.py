from datetime import UTC, datetime

from confluent_kafka import Message

from ingestion.kafka import MessagePosition, message_position
from osv_pipeline.messages import DeadLetter


def decoded_key(message: Message) -> str | None:
    """The message key as text; our keys are OSV IDs, so this is usually the ID."""
    key = message.key()
    return None if key is None else key.decode("utf-8", errors="replace")


def dead_letter(
    message: Message, error: Exception, *, stage: str, ecosystem: str | None
) -> DeadLetter:
    """Capture a failed message verbatim, with what went wrong and where."""
    position = message_position(message)
    cause = error.__cause__
    return DeadLetter(
        stage=stage,
        error_type=type(error).__name__,
        error_message=str(error),
        error_detail=None if cause is None else f"{type(cause).__name__}: {cause}",
        source_topic=position.topic,
        source_partition=position.partition,
        source_offset=position.offset,
        original_key=message.key(),
        original_value=message.value(),
        osv_id=decoded_key(message),
        ecosystem=ecosystem,
        failed_at=datetime.now(UTC),
    )


def dead_letter_key(letter: DeadLetter) -> str:
    """Key by OSV ID, so one record's failures stay in order on one partition."""
    position = MessagePosition(
        topic=letter.source_topic,
        partition=letter.source_partition,
        offset=letter.source_offset,
    )
    return letter.osv_id or position.label

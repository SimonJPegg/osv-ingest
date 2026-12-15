import json
from datetime import UTC, datetime

import pytest
from confluent_kafka import KafkaError, KafkaException, Message
from pydantic import ValidationError

from advisories.models import Advisory, AdvisorySource
from ingestion.exceptions import MessageDeserialisationError, PublishIncompleteError
from ingestion.sink import SinkCodecs, SinkOutcome, sink_batch
from osv_pipeline.messages import DeadLetter, ProcessedAdvisory
from tests.ingestion.codecs import read_dead_letter, write_dead_letter
from tests.ingestion.fakes import FakeConsumer, FakeProducer, partition


def read_processed(data: bytes | None) -> ProcessedAdvisory:
    """Test codec: processed messages are ProcessedAdvisory JSON instead of Avro."""
    try:
        return ProcessedAdvisory.model_validate_json(data or b"")
    except ValidationError as exc:
        raise MessageDeserialisationError() from exc


def codecs() -> SinkCodecs:
    """JSON in, real Avro dead letters out."""
    return SinkCodecs(
        read_processed=read_processed, write_dead_letter=write_dead_letter
    )


def processed_message(osv_id: str, *, offset: int, partition_no: int = 0) -> Message:
    """A processed message as the PyPI processor would publish it."""
    advisory = ProcessedAdvisory(
        osv_id=osv_id,
        ecosystem="PyPI",
        modified=datetime(2026, 12, 10, tzinfo=UTC),
        processor_version=1,
        payload=json.dumps({"id": osv_id, "modified": "2026-12-10T00:00:00Z"}),
    )
    return Message(
        topic="osv.processed",
        partition=partition_no,
        offset=offset,
        key=f"PyPI/{osv_id}".encode(),
        value=advisory.model_dump_json().encode(),
    )


def two_good() -> list[Message]:
    """Two valid processed messages on one partition."""
    return [processed_message("X-1", offset=0), processed_message("X-2", offset=1)]


def drain(consumer: FakeConsumer, producer: FakeProducer) -> SinkOutcome:
    """Consume everything unread as one batch and sink it."""
    return sink_batch(
        consumer.consume(num_messages=100),
        consumer=consumer,
        producer=producer,
        codecs=codecs(),
    )


def letters(producer: FakeProducer) -> list[DeadLetter]:
    """Every dead letter the sink sent, decoded."""
    return [read_dead_letter(m.value or b"") for m in producer.sent_to("osv.dlq")]


@pytest.mark.django_db
def test_a_batch_is_stored_and_then_committed() -> None:
    """Rows land, nothing is dead-lettered, and the offsets move past the batch."""
    consumer, producer = FakeConsumer(two_good()), FakeProducer()

    outcome = drain(consumer, producer)

    assert outcome == SinkOutcome(
        consumed=2, created=2, updated=0, unchanged=0, stale=0, dead_lettered=0
    )
    assert sorted(Advisory.objects.values_list("osv_id", flat=True)) == ["X-1", "X-2"]
    assert consumer.committed == {partition("osv.processed", 0): 2}
    assert producer.sent == []


@pytest.mark.django_db
def test_replaying_a_topic_stores_nothing_new() -> None:
    """A reset consumer group rebuilds by upsert: every message is unchanged."""
    drain(FakeConsumer(two_good()), FakeProducer())

    outcome = drain(FakeConsumer(two_good()), FakeProducer())

    assert (outcome.unchanged, outcome.created) == (2, 0)
    assert (Advisory.objects.count(), AdvisorySource.objects.count()) == (2, 2)


@pytest.mark.django_db(transaction=True)
def test_a_crash_after_the_db_commit_replays_without_duplicates() -> None:
    """Rows committed, offsets not: the restart sees them as unchanged."""
    # transaction=True: real COMMITs, as in production, not a test savepoint.
    crashed = FakeConsumer(two_good())
    with pytest.raises(PublishIncompleteError):
        drain(crashed, FakeProducer(undelivered=1))
    assert (Advisory.objects.count(), crashed.committed) == (2, {})

    restarted = FakeConsumer(two_good(), crashed.committed)
    outcome = drain(restarted, FakeProducer())

    assert (outcome.unchanged, Advisory.objects.count()) == (2, 2)
    assert restarted.committed == {partition("osv.processed", 0): 2}


@pytest.mark.django_db
def test_undecodable_bytes_are_dead_lettered_and_the_rest_stored() -> None:
    """A message that isn't a ProcessedAdvisory goes to osv.dlq, verbatim."""
    garbage = Message(
        topic="osv.processed", partition=0, offset=2, key=b"PyPI/BAD-1", value=b"\xff"
    )
    producer = FakeProducer()

    outcome = drain(FakeConsumer([*two_good(), garbage]), producer)

    [letter] = letters(producer)
    assert (letter.stage, letter.error_type) == (
        "postgres-sink",
        "MessageDeserialisationError",
    )
    assert (letter.original_value, letter.osv_id) == (b"\xff", "PyPI/BAD-1")
    assert (outcome.created, outcome.dead_lettered) == (2, 1)


@pytest.mark.django_db
def test_a_row_the_database_rejects_is_dead_lettered_alone() -> None:
    """The savepoint rolls back one bad row; its neighbours still commit."""
    too_long = "X-" + "9" * 200  # osv_id is varchar(128)
    batch = [
        processed_message("X-1", offset=0),
        processed_message(too_long, offset=1),
        processed_message("X-2", offset=2),
    ]
    producer = FakeProducer()

    outcome = drain(FakeConsumer(batch), producer)

    [letter] = letters(producer)
    assert (letter.error_type, letter.osv_id, letter.ecosystem) == (
        "DataError",
        too_long,
        "PyPI",
    )
    assert letter.error_detail is not None
    assert "too long" in letter.error_detail
    assert sorted(Advisory.objects.values_list("osv_id", flat=True)) == ["X-1", "X-2"]
    assert outcome.dead_lettered == 1


@pytest.mark.django_db
def test_an_unconfirmed_dead_letter_blocks_the_commit() -> None:
    """A rejected message is only acknowledged once it is safely on osv.dlq."""
    garbage = Message(
        topic="osv.processed", partition=0, offset=0, key=b"K", value=b"x"
    )
    consumer = FakeConsumer([garbage])

    with pytest.raises(PublishIncompleteError):
        drain(consumer, FakeProducer(fail_keys=frozenset({"K"})))

    assert consumer.committed == {}


@pytest.mark.django_db
def test_a_broker_error_message_stores_nothing() -> None:
    """Errors from Kafka itself aren't the record's fault, so nothing is skipped."""
    failed = Message(
        topic="osv.processed",
        partition=0,
        offset=0,
        error=KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED),
    )
    consumer = FakeConsumer([failed])

    with pytest.raises(KafkaException):
        drain(consumer, FakeProducer())

    assert (Advisory.objects.count(), consumer.committed) == (0, {})

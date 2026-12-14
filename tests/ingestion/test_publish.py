from datetime import UTC, datetime
from typing import Any

from ingestion.publish import publish_records
from osv_pipeline.messages import RawRecord
from tests.ingestion.fakes import FakeProducer


def record(osv_id: str, modified: datetime | None) -> RawRecord:
    """A minimal raw record; only key and modified matter to publishing."""
    return RawRecord(
        osv_id=osv_id,
        ecosystem="PyPI",
        modified=modified,
        fetched_at=datetime(2026, 12, 14, tzinfo=UTC),
        source="test",
        payload="{}",
    )


def publish(producer: FakeProducer, records: list[RawRecord]) -> Any:
    """Publish with a serialiser that just encodes the key, for easy asserting."""
    return publish_records(
        records,
        producer=producer,
        topic="osv.raw.pypi",
        serialise=lambda r: r.osv_id.encode(),
    )


def three_records() -> list[RawRecord]:
    """Out-of-order and missing timestamps, to exercise the cursor."""
    return [
        record("A", datetime(2024, 1, 1, tzinfo=UTC)),
        record("B", datetime(2026, 6, 1, tzinfo=UTC)),
        record("C", None),
    ]


def test_messages_are_keyed_by_osv_id_on_the_given_topic() -> None:
    """The key is what compaction keeps the latest value for."""
    producer = FakeProducer()

    publish(producer, three_records())

    assert producer.sent == [
        ("osv.raw.pypi", "A", b"A"),
        ("osv.raw.pypi", "B", b"B"),
        ("osv.raw.pypi", "C", b"C"),
    ]


def test_a_fully_delivered_batch_is_complete() -> None:
    """Counts come from delivery reports, and the cursor is the newest modified."""
    producer = FakeProducer()

    outcome = publish(producer, three_records())

    assert producer.flushed
    assert (outcome.fetched, outcome.published, outcome.complete) == (3, 3, True)
    assert outcome.newest_modified == datetime(2026, 6, 1, tzinfo=UTC)


def test_a_failed_delivery_makes_the_batch_incomplete() -> None:
    """One broker rejection is enough to stop the cursor moving."""
    outcome = publish(FakeProducer(fail_keys=frozenset({"B"})), three_records())

    assert (outcome.published, outcome.failed, outcome.complete) == (2, 1, False)
    assert outcome.first_error == "broker said no"


def test_messages_left_after_flush_make_the_batch_incomplete() -> None:
    """A flush timeout means some records may never have reached Kafka."""
    outcome = publish(FakeProducer(undelivered=1), three_records())

    assert (outcome.undelivered, outcome.complete) == (1, False)


def test_a_full_local_queue_is_retried_once() -> None:
    """BufferError means 'wait for space', not 'give up'."""
    producer = FakeProducer(full_once=True)

    outcome = publish(producer, three_records())

    assert [key for _, key, _ in producer.sent] == ["A", "B", "C"]
    assert outcome.complete


def test_an_empty_batch_is_complete_with_no_cursor() -> None:
    """Nothing fetched is not a failure, but gives no cursor to sync from."""
    outcome = publish(FakeProducer(), [])

    assert (outcome.fetched, outcome.complete, outcome.newest_modified) == (
        0,
        True,
        None,
    )

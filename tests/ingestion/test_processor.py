import io
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import fastavro
import pytest
from confluent_kafka import KafkaError, KafkaException, Message
from pydantic import ValidationError

from ingestion.exceptions import (
    MessageDeserialisationError,
    MessageSerialisationError,
    PublishIncompleteError,
)
from ingestion.processor import (
    BatchOutcome,
    ProcessorCodecs,
    process_batch,
)
from osv_pipeline.ecosystems.pypi import pypi_spec
from osv_pipeline.messages import DeadLetter, ProcessedAdvisory, RawRecord
from tests.ingestion.fakes import FakeConsumer, FakeProducer, Produced, partition


def read_raw(data: bytes | None) -> RawRecord:
    """Test codec: raw messages are RawRecord JSON instead of Avro."""
    try:
        return RawRecord.model_validate_json(data or b"")
    except ValidationError as exc:
        raise MessageDeserialisationError() from exc


def write_processed(advisory: ProcessedAdvisory) -> bytes:
    """Test codec: encode the key, so tests can see what went where."""
    if advisory.summary == "unencodable":
        raise MessageSerialisationError()
    return f"processed:{advisory.osv_id}".encode()


def dead_letter_schema() -> Any:
    """The real contract, so dead-letter tests also exercise the .avsc."""
    path = Path(__file__).parents[2] / "schemas" / "dead_letter" / "v1.avsc"
    return fastavro.parse_schema(json.loads(path.read_text()))


def write_dead_letter(letter: DeadLetter) -> bytes:
    """Test codec: real Avro, because JSON can't carry non-UTF-8 original bytes."""
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, dead_letter_schema(), letter.model_dump())
    return buffer.getvalue()


def read_dead_letter(data: bytes) -> DeadLetter:
    """Decode what write_dead_letter produced."""
    decoded = fastavro.schemaless_reader(io.BytesIO(data), dead_letter_schema())
    return DeadLetter.model_validate(decoded)


def codecs() -> ProcessorCodecs:
    """The JSON test codecs in place of the registry-backed Avro ones."""
    return ProcessorCodecs(
        read_raw=read_raw,
        write_processed=write_processed,
        write_dead_letter=write_dead_letter,
    )


def django_payload() -> str:
    """A real record, so the happy path runs the real processor."""
    path = Path(__file__).parents[1] / "fixtures" / "osv" / "GHSA-2m34-jcjv-45xf.json"
    return path.read_text()


def raw_message(osv_id: str, payload: str, *, partition: int, offset: int) -> Message:
    """A message as the PyPI ingest job would have published it."""
    record = RawRecord(
        osv_id=osv_id,
        ecosystem="PyPI",
        fetched_at=datetime(2026, 12, 14, tzinfo=UTC),
        source="test",
        payload=payload,
    )
    return Message(
        topic="osv.raw.pypi",
        partition=partition,
        offset=offset,
        key=osv_id.encode(),
        value=record.model_dump_json().encode(),
    )


def minimal(osv_id: str, **fields: str) -> str:
    """The smallest valid OSV payload."""
    return json.dumps({"id": osv_id, "modified": "2024-01-01T00:00:00Z"} | fields)


def good_log() -> list[Message]:
    """Three good records across two partitions."""
    return [
        raw_message("GHSA-2m34-jcjv-45xf", django_payload(), partition=0, offset=0),
        raw_message("X-1", minimal("X-1"), partition=0, offset=1),
        raw_message("X-2", minimal("X-2"), partition=1, offset=0),
    ]


def run_batch(
    messages: list[Message], consumer: FakeConsumer, producer: FakeProducer
) -> BatchOutcome:
    """Process one batch with the test codecs and the real PyPI spec."""
    return process_batch(
        messages,
        consumer=consumer,
        producer=producer,
        codecs=codecs(),
        spec=pypi_spec(),
    )


def drain(consumer: FakeConsumer, producer: FakeProducer) -> BatchOutcome:
    """Consume everything unread as one batch and process it."""
    return run_batch(consumer.consume(num_messages=100), consumer, producer)


def letters(producer: FakeProducer) -> list[DeadLetter]:
    """Decode every dead letter the producer sent."""
    return [read_dead_letter(m.value or b"") for m in producer.sent_to("osv.dlq")]


def test_good_records_reach_osv_processed_keyed_by_ecosystem() -> None:
    """Each record becomes PyPI/<osv_id> on the one processed topic."""
    producer = FakeProducer()

    outcome = drain(FakeConsumer(good_log()), producer)

    assert producer.sent_to("osv.processed") == [
        Produced(
            topic="osv.processed",
            key=f"PyPI/{osv_id}",
            value=f"processed:{osv_id}".encode(),
        )
        for osv_id in ("GHSA-2m34-jcjv-45xf", "X-1", "X-2")
    ]
    assert outcome == BatchOutcome(consumed=3, processed=3, dead_lettered=0)


def test_offsets_are_committed_after_the_flush() -> None:
    """The commit is one past the last offset handled, for each partition."""
    consumer, producer = FakeConsumer(good_log()), FakeProducer()

    drain(consumer, producer)

    assert producer.flushed
    assert consumer.committed == {
        partition("osv.raw.pypi", 0): 2,
        partition("osv.raw.pypi", 1): 1,
    }


@pytest.mark.parametrize(
    "producer",
    [FakeProducer(undelivered=1), FakeProducer(fail_keys=frozenset({"PyPI/X-1"}))],
    ids=["flush-timeout", "broker-rejected"],
)
def test_an_unconfirmed_batch_is_not_committed(producer: FakeProducer) -> None:
    """If Kafka didn't confirm everything, the offsets must stay where they were."""
    consumer = FakeConsumer(good_log())

    with pytest.raises(PublishIncompleteError):
        drain(consumer, producer)

    assert consumer.committed == {}


def test_a_crash_before_the_commit_replays_the_batch() -> None:
    """A restarted consumer resumes from the last commit and reprocesses."""
    crashed = FakeConsumer(good_log())
    with pytest.raises(PublishIncompleteError):
        drain(crashed, FakeProducer(undelivered=1))

    restarted, producer = FakeConsumer(good_log(), crashed.committed), FakeProducer()
    drain(restarted, producer)

    assert len(producer.sent_to("osv.processed")) == 3
    assert restarted.committed == {
        partition("osv.raw.pypi", 0): 2,
        partition("osv.raw.pypi", 1): 1,
    }


def test_a_committed_batch_is_not_replayed_after_restart() -> None:
    """Once committed, a restart starts after the batch, not at the beginning."""
    first = FakeConsumer(good_log())
    drain(first, FakeProducer())

    restarted = FakeConsumer(good_log(), first.committed)

    assert restarted.consume(num_messages=100) == []


def test_an_unparseable_record_is_dead_lettered_with_its_cause() -> None:
    """Bad JSON lands on osv.dlq verbatim, with the error, its cause and stage."""
    bad = raw_message("BROKEN-1", "{not json", partition=1, offset=7)
    producer = FakeProducer()

    outcome = drain(FakeConsumer([bad]), producer)

    [letter] = letters(producer)
    assert (letter.stage, letter.error_type) == ("pypi-processor", "RecordParseError")
    assert letter.error_message == "payload is not a valid OSV record"
    assert letter.error_detail is not None
    assert letter.error_detail.startswith("ValidationError")
    assert (letter.source_topic, letter.source_partition, letter.source_offset) == (
        "osv.raw.pypi",
        1,
        7,
    )
    assert (letter.original_key, letter.original_value) == (bad.key(), bad.value())
    assert (letter.osv_id, letter.ecosystem) == ("BROKEN-1", "PyPI")
    assert outcome == BatchOutcome(consumed=1, processed=0, dead_lettered=1)


def test_dead_letters_are_keyed_by_osv_id() -> None:
    """One record's failures share a key, so they stay in order on one partition."""
    producer = FakeProducer()

    drain(FakeConsumer([raw_message("X-9", "{}", partition=0, offset=0)]), producer)

    assert [m.key for m in producer.sent_to("osv.dlq")] == ["X-9"]


def test_undecodable_bytes_are_dead_lettered_verbatim() -> None:
    """Bytes that aren't a RawRecord at all survive, so they can be inspected."""
    garbage = Message(
        topic="osv.raw.pypi", partition=0, offset=3, key=None, value=b"\x00\xffjunk"
    )
    producer = FakeProducer()

    drain(FakeConsumer([garbage]), producer)

    [letter] = letters(producer)
    assert letter.error_type == "MessageDeserialisationError"
    assert (letter.original_value, letter.original_key, letter.osv_id) == (
        b"\x00\xffjunk",
        None,
        None,
    )
    assert [m.key for m in producer.sent_to("osv.dlq")] == ["osv.raw.pypi[0]@3"]


def test_a_mis_keyed_record_is_dead_lettered() -> None:
    """A payload whose id disagrees with its key must not be stored under that key."""
    producer = FakeProducer()

    drain(
        FakeConsumer([raw_message("X-1", minimal("X-2"), partition=0, offset=0)]),
        producer,
    )

    assert [letter.error_type for letter in letters(producer)] == [
        "RecordIdMismatchError"
    ]


def test_an_unencodable_advisory_is_dead_lettered_not_retried_forever() -> None:
    """Otherwise one record that can't be encoded would crash every replay."""
    payload = minimal("X-1", summary="unencodable")
    producer = FakeProducer()

    drain(FakeConsumer([raw_message("X-1", payload, partition=0, offset=0)]), producer)

    assert [letter.error_type for letter in letters(producer)] == [
        "MessageSerialisationError"
    ]


def test_a_mixed_batch_is_routed_and_committed_as_one() -> None:
    """Good and bad records share one flush; the offset covers both."""
    log = [*good_log(), raw_message("BROKEN-1", "{}", partition=0, offset=2)]
    consumer, producer = FakeConsumer(log), FakeProducer()

    outcome = drain(consumer, producer)

    assert outcome == BatchOutcome(consumed=4, processed=3, dead_lettered=1)
    assert consumer.committed[partition("osv.raw.pypi", 0)] == 3


def test_an_unconfirmed_dead_letter_also_blocks_the_commit() -> None:
    """A rejected record is only acknowledged once it is safely on osv.dlq."""
    consumer = FakeConsumer([raw_message("X-9", "{}", partition=0, offset=0)])

    with pytest.raises(PublishIncompleteError):
        drain(consumer, FakeProducer(fail_keys=frozenset({"X-9"})))

    assert consumer.committed == {}


def test_a_broker_error_message_stops_the_stage() -> None:
    """Errors from Kafka itself aren't the record's fault, so nothing is skipped."""
    failed = Message(
        topic="osv.raw.pypi",
        partition=0,
        offset=0,
        error=KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED),
    )
    consumer, producer = FakeConsumer([failed]), FakeProducer()

    with pytest.raises(KafkaException):
        drain(consumer, producer)

    assert (producer.sent, consumer.committed) == ([], {})


def test_only_the_offsets_consumed_so_far_are_committed() -> None:
    """A batch smaller than the log commits up to its end, not past unread messages."""
    consumer = FakeConsumer(good_log())

    run_batch(consumer.consume(num_messages=1), consumer, FakeProducer())

    assert consumer.committed == {partition("osv.raw.pypi", 0): 1}

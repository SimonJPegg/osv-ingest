import json
from collections.abc import Callable
from datetime import UTC, datetime

import pytest
from confluent_kafka import KafkaError, KafkaException, Message
from pydantic import ValidationError

from messaging.exceptions import (
    MessageDeserialisationError,
    MessageSerialisationError,
    PublishIncompleteError,
)
from messaging.messages import DeadLetter, IngestIssue, ProcessedAdvisory, RawRecord
from osv_errors import InfrastructureError, RecordError
from stages.osv_schemas import load_validators
from stages.processing.ecosystems.pypi import pypi_spec
from stages.processing.schema_validation import SchemaFinding, validate_schema
from stages.processor import (
    BatchOutcome,
    ProcessorCodecs,
    process_batch,
)
from tests.messaging.fakes import FakeConsumer, FakeProducer, Produced, partition
from tests.stages.codecs import osv_fixture, read_dead_letter, write_dead_letter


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


def write_issue(issue: IngestIssue) -> bytes:
    """Test codec: issues are JSON, so tests can read every field back."""
    return issue.model_dump_json().encode()


def no_findings(payload: str) -> tuple[SchemaFinding, ...]:
    """Validation that never objects, so most tests ignore the schema entirely."""
    return ()


def real_validation() -> Callable[[str], tuple[SchemaFinding, ...]]:
    """The real OSV schemas, loaded once for the test that asks for them."""
    validators = load_validators()
    return lambda payload: validate_schema(payload, validators)


def codecs(
    *,
    check_schema: Callable[[str], tuple[SchemaFinding, ...]] = no_findings,
    issue_writer: Callable[[IngestIssue], bytes] = write_issue,
) -> ProcessorCodecs:
    """The JSON test codecs in place of the registry-backed Avro ones."""
    return ProcessorCodecs(
        read_raw=read_raw,
        check_schema=check_schema,
        write_processed=write_processed,
        write_issue=issue_writer,
        write_dead_letter=write_dead_letter,
    )


def django_payload() -> str:
    """A real record, so the happy path runs the real processor."""
    return osv_fixture("GHSA-2m34-jcjv-45xf")


def raw_message(
    osv_id: str,
    payload: str,
    *,
    partition: int,
    offset: int,
    ingest_run_id: int | None = None,
) -> Message:
    """A message as the PyPI ingest job would have published it."""
    record = RawRecord(
        osv_id=osv_id,
        ecosystem="PyPI",
        fetched_at=datetime(2026, 12, 14, tzinfo=UTC),
        source="test",
        ingest_run_id=ingest_run_id,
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
    messages: list[Message],
    consumer: FakeConsumer,
    producer: FakeProducer,
    stage_codecs: ProcessorCodecs | None = None,
) -> BatchOutcome:
    """Process one batch with the test codecs and the real PyPI spec."""
    return process_batch(
        messages,
        consumer=consumer,
        producer=producer,
        codecs=stage_codecs or codecs(),
        spec=pypi_spec(),
    )


def drain(
    consumer: FakeConsumer,
    producer: FakeProducer,
    stage_codecs: ProcessorCodecs | None = None,
) -> BatchOutcome:
    """Consume everything unread as one batch and process it."""
    messages = consumer.consume(num_messages=100)
    return run_batch(messages, consumer, producer, stage_codecs)


def letters(producer: FakeProducer) -> list[DeadLetter]:
    """Decode every dead letter the producer sent."""
    return [read_dead_letter(m.value or b"") for m in producer.sent_to("osv.dlq")]


def issues(producer: FakeProducer) -> list[IngestIssue]:
    """Decode every issue the producer sent."""
    return [
        IngestIssue.model_validate_json(m.value or b"")
        for m in producer.sent_to("osv.issues")
    ]


def django_with(**fields: object) -> str:
    """The real Django advisory, with some fields added or overridden."""
    return json.dumps(json.loads(django_payload()) | fields)


def checked(payload: str, *, run_id: int | None = None) -> list[Message]:
    """One Django-keyed raw message, as the ingest job would publish it."""
    return [
        raw_message(
            "GHSA-2m34-jcjv-45xf", payload, partition=0, offset=0, ingest_run_id=run_id
        )
    ]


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
    assert outcome == BatchOutcome(consumed=3, processed=3, issues=0, dead_lettered=0)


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
    assert outcome == BatchOutcome(consumed=1, processed=0, issues=0, dead_lettered=1)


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

    assert outcome == BatchOutcome(consumed=4, processed=3, issues=0, dead_lettered=1)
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


def test_a_schema_violation_is_an_issue_and_the_record_still_goes_through() -> None:
    """Findings are caveats: the advisory is stored, and the issue says why to look."""
    producer, consumer = (
        FakeProducer(),
        FakeConsumer(checked(django_with(bogus=1), run_id=7)),
    )

    outcome = drain(consumer, producer, codecs(check_schema=real_validation()))

    [issue] = issues(producer)
    assert (issue.osv_id, issue.ecosystem, issue.stage, issue.reason) == (
        "GHSA-2m34-jcjv-45xf",
        "PyPI",
        "pypi-processor",
        "schema_invalid",
    )
    assert "bogus" in issue.detail
    assert issue.ingest_run_id == 7
    assert [m.key for m in producer.sent_to("osv.issues")] == ["GHSA-2m34-jcjv-45xf"]
    assert len(producer.sent_to("osv.processed")) == 1
    assert outcome == BatchOutcome(consumed=1, processed=1, issues=1, dead_lettered=0)
    assert consumer.committed == {partition("osv.raw.pypi", 0): 1}


def test_a_timestamp_the_schema_rejects_but_the_processor_accepts_is_an_issue() -> None:
    """OSV wants a Z suffix; the processor reads any offset, the schema objects."""
    payload = django_with(modified="2024-09-20T15:46:33+00:00")
    producer = FakeProducer()

    drain(
        FakeConsumer(checked(payload)), producer, codecs(check_schema=real_validation())
    )

    assert [i.reason for i in issues(producer)] == ["schema_invalid"]
    assert len(producer.sent_to("osv.processed")) == 1


def test_one_record_can_have_several_issues() -> None:
    """An unknown version and a violation are separate findings, in order."""
    payload = django_with(schema_version="1.10.0", bogus=1)
    producer = FakeProducer()

    outcome = drain(
        FakeConsumer(checked(payload)), producer, codecs(check_schema=real_validation())
    )

    assert [i.reason for i in issues(producer)] == [
        "unknown_schema_version",
        "schema_invalid",
    ]
    assert outcome == BatchOutcome(consumed=1, processed=1, issues=2, dead_lettered=0)


def test_a_clean_record_produces_no_issue() -> None:
    """The real Django advisory is valid under its declared schema."""
    producer = FakeProducer()

    outcome = drain(
        FakeConsumer(checked(django_payload())),
        producer,
        codecs(check_schema=real_validation()),
    )

    assert producer.sent_to("osv.issues") == []
    assert outcome == BatchOutcome(consumed=1, processed=1, issues=0, dead_lettered=0)


def test_a_dead_lettered_record_gets_no_issue() -> None:
    """Issues are for records that went through; a rejected one has its dead letter."""
    payload = django_with(id="GHSA-other", bogus=1)
    producer = FakeProducer()

    outcome = drain(
        FakeConsumer(checked(payload)), producer, codecs(check_schema=real_validation())
    )

    assert producer.sent_to("osv.issues") == []
    assert outcome == BatchOutcome(consumed=1, processed=0, issues=0, dead_lettered=1)


def test_an_unconfirmed_issue_blocks_the_commit() -> None:
    """The record isn't acknowledged until its issue is safely on osv.issues."""
    consumer = FakeConsumer(checked(django_with(bogus=1)))
    producer = FakeProducer(fail_keys=frozenset({"GHSA-2m34-jcjv-45xf"}))

    with pytest.raises(PublishIncompleteError):
        drain(consumer, producer, codecs(check_schema=real_validation()))

    assert consumer.committed == {}


def test_an_issue_that_cannot_be_encoded_dead_letters_the_record() -> None:
    """Nothing is half-sent: no advisory without its issue, and no endless retry."""

    def cannot_encode(issue: IngestIssue) -> bytes:
        raise MessageSerialisationError

    producer = FakeProducer()

    outcome = drain(
        FakeConsumer(checked(django_with(bogus=1))),
        producer,
        codecs(check_schema=real_validation(), issue_writer=cannot_encode),
    )

    assert producer.sent_to("osv.processed") == []
    assert producer.sent_to("osv.issues") == []
    assert [letter.error_type for letter in letters(producer)] == [
        "MessageSerialisationError"
    ]
    assert outcome == BatchOutcome(consumed=1, processed=0, issues=0, dead_lettered=1)


def named(name: str) -> str:
    """The real Django advisory with every PyPI package name replaced."""
    record = json.loads(django_payload())
    for entry in record["affected"]:
        entry["package"]["name"] = name
    return json.dumps(record)


def test_a_non_normalised_package_name_is_an_issue_and_the_record_goes_through() -> (
    None
):
    """The read side matches names exactly, so a bad one is reported, not dropped."""
    producer = FakeProducer()

    outcome = drain(FakeConsumer(checked(named("Django"))), producer)

    [issue] = issues(producer)
    assert (issue.reason, issue.stage) == (
        "non_normalised_package_name",
        "pypi-processor",
    )
    assert issue.detail == "Django (expected django)"
    assert len(producer.sent_to("osv.processed")) == 1
    assert outcome == BatchOutcome(consumed=1, processed=1, issues=1, dead_lettered=0)


def test_schema_findings_come_before_the_ecosystems_own_findings() -> None:
    """A fixed order keeps one record's issues reproducible between runs."""
    payload = json.dumps(json.loads(named("Django")) | {"bogus": 1})
    producer = FakeProducer()

    drain(
        FakeConsumer(checked(payload)), producer, codecs(check_schema=real_validation())
    )

    assert [i.reason for i in issues(producer)] == [
        "schema_invalid",
        "non_normalised_package_name",
    ]


def test_a_normalised_name_adds_no_issue() -> None:
    """The real Django advisory is already clean, so nothing extra is reported."""
    producer = FakeProducer()

    drain(FakeConsumer(checked(django_payload())), producer)

    assert issues(producer) == []


class OddRecordError(RecordError):
    """A record failure the processor has never heard of by name."""

    def __init__(self) -> None:
        super().__init__("an odd problem with one record")


class BrokerDownError(InfrastructureError):
    """A dependency failure the processor has never heard of by name."""

    def __init__(self) -> None:
        super().__init__("the dependency is down")


def failing_read_raw(error: Exception) -> ProcessorCodecs:
    """Codecs whose raw reader raises the given error for every message."""

    def read(data: bytes | None) -> RawRecord:
        raise error

    return codecs().model_copy(update={"read_raw": read})


def test_any_record_error_is_dead_lettered_without_being_named_in_the_processor() -> (
    None
):
    """The category decides: a new RecordError needs no change to the processor."""
    consumer, producer = FakeConsumer(good_log()), FakeProducer()

    outcome = drain(consumer, producer, failing_read_raw(OddRecordError()))

    assert outcome == BatchOutcome(consumed=3, processed=0, issues=0, dead_lettered=3)
    assert {letter.error_type for letter in letters(producer)} == {"OddRecordError"}
    assert consumer.committed != {}


def test_an_infrastructure_error_stops_the_stage_instead_of_losing_the_record() -> None:
    """Dead-lettering a dependency failure would drop records that a restart saves."""
    consumer, producer = FakeConsumer(good_log()), FakeProducer()

    with pytest.raises(BrokerDownError):
        drain(consumer, producer, failing_read_raw(BrokerDownError()))

    assert producer.sent_to("osv.dlq") == []
    assert consumer.committed == {}

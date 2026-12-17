"""The real clickhouse/init.sql against real Kafka, on throwaway topics and database."""

import base64
import json
import os
import re
import time
import urllib.request
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka.admin import AdminClient
from confluent_kafka.schema_registry.error import SchemaRegistryError
from django.conf import settings
from pydantic import BaseModel, ConfigDict

from ingestion.avro import avro_serialiser, load_schema, registry_client
from ingestion.kafka import TopicSpec, make_producer
from ingestion.provisioning import configure_subjects, create_topics
from ingestion.publish import Outbound, send_and_flush
from osv_pipeline.messages import DeadLetter, IngestIssue, ProcessedAdvisory

pytestmark = pytest.mark.integration

ROWS_EXPECTED = 3
HISTORY_ROWS_EXPECTED = 3


class Stack(BaseModel):
    """Names for one test run only, so real topics and tables are untouched."""

    model_config = ConfigDict(frozen=True)

    suffix: str

    @property
    def database(self) -> str:
        """A database of its own, holding copies of every table in init.sql."""
        return f"test_{self.suffix}"

    @property
    def issues_topic(self) -> str:
        """Stands in for osv.issues."""
        return f"test-{self.suffix}.issues"

    @property
    def dlq_topic(self) -> str:
        """Stands in for osv.dlq."""
        return f"test-{self.suffix}.dlq"

    @property
    def processed_topic(self) -> str:
        """Stands in for osv.processed."""
        return f"test-{self.suffix}.processed"


def clickhouse(sql: str, *, database: str = "default") -> str:
    """Run one statement over ClickHouse's HTTP interface and return the body."""
    host = f"localhost:{os.environ.get('CLICKHOUSE_HTTP_PORT', '8123')}"
    login = f"{os.environ['CLICKHOUSE_USER']}:{os.environ['CLICKHOUSE_PASSWORD']}"
    request = urllib.request.Request(
        f"http://{host}/?database={database}",
        data=sql.encode(),
        headers={"Authorization": "Basic " + base64.b64encode(login.encode()).decode()},
    )
    # Fixed http scheme and our own host, so S310's file:// worry doesn't apply.
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
        return response.read().decode()


def rows(sql: str, stack: Stack) -> list[dict[str, Any]]:
    """Query the throwaway database and decode the JSON lines."""
    body = clickhouse(f"{sql} FORMAT JSONEachRow", database=stack.database)
    return [json.loads(line) for line in body.splitlines()]


def init_statements(stack: Stack) -> list[str]:
    """The real init.sql, pointed at this run's topics and consumer groups."""
    path = Path(__file__).parents[2] / "clickhouse" / "init.sql"
    text = re.sub(r"^\s*--.*$", "", path.read_text(), flags=re.MULTILINE)
    text = (
        text.replace("'osv.issues'", f"'{stack.issues_topic}'")
        .replace("'osv.dlq'", f"'{stack.dlq_topic}'")
        .replace("'osv.processed'", f"'{stack.processed_topic}'")
        .replace("'osv-clickhouse-issues'", f"'{stack.suffix}-issues'")
        .replace("'osv-clickhouse-dlq'", f"'{stack.suffix}-dlq'")
        .replace("'osv-clickhouse-processed'", f"'{stack.suffix}-processed'")
    )
    # If the file renames a topic, fail here rather than consume the real one.
    assert "'osv." not in text
    statements = [part.strip() for part in text.split(";") if part.strip()]
    # The throwaway database is created by the fixture, not by the file.
    return [s for s in statements if not s.startswith(("CREATE DATABASE", "USE "))]


def provision(stack: Stack) -> None:
    """Create the topics, their schemas and the ClickHouse tables."""
    specs = (
        TopicSpec(
            name=stack.issues_topic,
            partitions=1,
            config={},
            value_schema="ingest_issue/v1",
        ),
        TopicSpec(
            name=stack.dlq_topic,
            partitions=1,
            config={},
            value_schema="dead_letter/v1",
        ),
        TopicSpec(
            name=stack.processed_topic,
            partitions=1,
            config={},
            value_schema="processed_advisory/v1",
        ),
    )
    create_topics(
        AdminClient({"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS}), specs
    )
    configure_subjects(registry_client(), specs)
    clickhouse(f"CREATE DATABASE {stack.database}")
    for statement in init_statements(stack):
        clickhouse(statement, database=stack.database)


def messages(stack: Stack) -> list[Outbound]:
    """Garbage first, so the good messages prove the consumer carried on past it."""
    registry = registry_client()
    encode_issue = avro_serialiser(
        registry, load_schema("ingest_issue/v1"), stack.issues_topic
    )
    encode_letter = avro_serialiser(
        registry, load_schema("dead_letter/v1"), stack.dlq_topic
    )
    when = datetime(2026, 12, 14, 13, 0, tzinfo=UTC)
    issue = IngestIssue(
        osv_id="GHSA-2m34-jcjv-45xf",
        ecosystem="PyPI",
        stage="pypi-processor",
        reason="schema_invalid",
        detail="/: Additional properties are not allowed",
        occurred_at=when,
        ingest_run_id=7,
    )
    full = DeadLetter(
        stage="pypi-processor",
        error_type="RecordParseError",
        error_message="payload is not a valid OSV record",
        error_detail="ValidationError: modified: Field required",
        source_topic="osv.raw.pypi",
        source_partition=1,
        source_offset=41,
        original_key=b"BROKEN-1",
        original_value=b"\x00\xff not even utf-8",
        osv_id="BROKEN-1",
        ecosystem="PyPI",
        failed_at=when,
    )
    sparse = DeadLetter(
        stage="postgres-sink",
        error_type="MessageDeserialisationError",
        error_message="message could not be deserialised",
        source_topic="osv.processed",
        source_partition=0,
        source_offset=3,
        failed_at=when,
    )
    return [
        *processed_messages(stack),
        Outbound(topic=stack.issues_topic, key="garbage", value=b"not avro"),
        Outbound(topic=stack.issues_topic, key=issue.osv_id, value=encode_issue(issue)),
        Outbound(topic=stack.dlq_topic, key="BROKEN-1", value=encode_letter(full)),
        Outbound(topic=stack.dlq_topic, key="s", value=encode_letter(sparse)),
    ]


def processed_messages(stack: Stack) -> list[Outbound]:
    """Two versions of one record, the first sent twice, and one sparse record."""
    encode = avro_serialiser(
        registry_client(), load_schema("processed_advisory/v1"), stack.processed_topic
    )
    first = ProcessedAdvisory(
        osv_id="GHSA-2m34-jcjv-45xf",
        ecosystem="PyPI",
        modified=datetime(2026, 1, 1, tzinfo=UTC),
        published=datetime(2020, 6, 3, tzinfo=UTC),
        summary="XSS in Django",
        schema_version="1.7.3",
        processor_version=1,
        payload='{"id": "GHSA-2m34-jcjv-45xf", "v": 1}',
    )
    second = first.model_copy(
        update={
            "modified": datetime(2026, 2, 1, tzinfo=UTC),
            "withdrawn": datetime(2026, 2, 1, tzinfo=UTC),
            "payload": '{"id": "GHSA-2m34-jcjv-45xf", "v": 2}',
        }
    )
    sparse = ProcessedAdvisory(
        osv_id="MAL-1",
        ecosystem="PyPI",
        modified=datetime(2026, 1, 1, tzinfo=UTC),
        processor_version=1,
        payload="{}",
    )
    return [
        Outbound(topic=stack.processed_topic, key=f"PyPI/{m.osv_id}", value=encode(m))
        for m in (first, first, second, sparse)
    ]


def wait_for_history(stack: Stack, timeout: float = 60.0) -> None:
    """Wait until every distinct processed version has reached advisory_history."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        # Distinct, because the duplicate may or may not be collapsed yet.
        count = int(
            clickhouse(
                "SELECT uniqExact(osv_id, modified) FROM advisory_history",
                database=stack.database,
            )
        )
        if count >= HISTORY_ROWS_EXPECTED:
            return
        time.sleep(1)
    pytest.fail(f"expected processed messages in advisory_history within {timeout}s")


def wait_for_rows(stack: Stack, expected: int, timeout: float = 60.0) -> None:
    """The Kafka engine flushes every few seconds, so poll rather than sleep once."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        count = int(
            clickhouse("SELECT count() FROM ingest_issues", database=stack.database)
        )
        if count >= expected:
            return
        time.sleep(1)
    pytest.fail(f"expected {expected} rows in ingest_issues within {timeout}s")


def teardown(stack: Stack) -> None:
    """Drop the database (which stops its consumers), then the topics and subjects."""
    clickhouse(f"DROP DATABASE IF EXISTS {stack.database} SYNC")
    names = [stack.issues_topic, stack.dlq_topic, stack.processed_topic]
    admin = AdminClient({"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS})
    for future in admin.delete_topics(names).values():
        future.result()
    registry = registry_client()
    for name in names:
        try:
            registry.delete_subject(f"{name}-value", permanent=False)
            registry.delete_subject(f"{name}-value", permanent=True)
        except SchemaRegistryError:
            pass  # nothing was registered, e.g. provisioning failed part-way


@pytest.fixture(scope="module")
def loaded() -> Iterator[Stack]:
    """Throwaway topics and tables, loaded once with every message the tests read."""
    stack = Stack(suffix=uuid.uuid4().hex[:10])
    try:
        provision(stack)
        report = send_and_flush(
            messages(stack), producer=make_producer("test-clickhouse")
        )
        assert report.complete
        wait_for_rows(stack, ROWS_EXPECTED)
        wait_for_history(stack)
        yield stack
    finally:
        teardown(stack)


def test_an_issue_lands_as_accepted_with_its_reason(loaded: Stack) -> None:
    [row] = rows("SELECT * FROM ingest_issues WHERE outcome = 'accepted'", loaded)

    assert (row["stage"], row["reason"], row["osv_id"], row["ecosystem"]) == (
        "pypi-processor",
        "schema_invalid",
        "GHSA-2m34-jcjv-45xf",
        "PyPI",
    )
    assert row["ingest_run_id"] == 7
    assert row["detail"] == "/: Additional properties are not allowed"


def test_an_issue_has_no_source_position(loaded: Stack) -> None:
    [row] = rows("SELECT * FROM ingest_issues WHERE outcome = 'accepted'", loaded)

    assert (row["source_topic"], row["source_partition"], row["source_offset"]) == (
        "",
        None,
        None,
    )


def test_a_dead_letter_lands_as_rejected_with_the_error_type_as_reason(
    loaded: Stack,
) -> None:
    [row] = rows("SELECT * FROM ingest_issues WHERE osv_id = 'BROKEN-1'", loaded)

    assert (row["outcome"], row["stage"], row["reason"]) == (
        "rejected",
        "pypi-processor",
        "RecordParseError",
    )
    assert row["detail"] == (
        "payload is not a valid OSV record (ValidationError: modified: Field required)"
    )
    assert (row["source_topic"], row["source_partition"], row["source_offset"]) == (
        "osv.raw.pypi",
        1,
        41,
    )


def test_a_dead_letter_with_missing_fields_gets_empty_text_and_no_numbers(
    loaded: Stack,
) -> None:
    [row] = rows("SELECT * FROM ingest_issues WHERE stage = 'postgres-sink'", loaded)

    assert (row["osv_id"], row["ecosystem"]) == ("", "")
    assert row["detail"] == "message could not be deserialised"
    assert row["ingest_run_id"] is None


def test_a_dead_letters_original_bytes_are_not_stored(loaded: Stack) -> None:
    columns = {c["name"] for c in rows("DESCRIBE TABLE ingest_issues", loaded)}

    assert not {"original_key", "original_value"} & columns


def test_a_message_that_is_not_avro_is_recorded_and_does_not_stall_the_consumer(
    loaded: Stack,
) -> None:
    [error] = rows("SELECT * FROM kafka_errors", loaded)

    assert error["kafka_topic"] == loaded.issues_topic
    assert "magic byte" in error["error"]
    assert error["raw_message"] == "not avro"
    # The good issue sat after the garbage on the same partition, and still arrived.
    assert rows("SELECT * FROM ingest_issues WHERE outcome = 'accepted'", loaded)


def test_each_row_records_where_it_was_read_from(loaded: Stack) -> None:
    issue_rows = rows("SELECT * FROM ingest_issues ORDER BY outcome", loaded)

    assert {(r["kafka_topic"], r["outcome"]) for r in issue_rows} == {
        (loaded.issues_topic, "accepted"),
        (loaded.dlq_topic, "rejected"),
    }
    # The issue is offset 1: the garbage message took offset 0.
    [accepted] = [r for r in issue_rows if r["outcome"] == "accepted"]
    assert int(accepted["kafka_offset"]) == 1


def test_every_version_of_a_record_is_kept(loaded: Stack) -> None:
    versions = rows(
        "SELECT modified, payload FROM advisory_history FINAL "
        "WHERE osv_id = 'GHSA-2m34-jcjv-45xf' ORDER BY modified",
        loaded,
    )

    assert [v["payload"] for v in versions] == [
        '{"id": "GHSA-2m34-jcjv-45xf", "v": 1}',
        '{"id": "GHSA-2m34-jcjv-45xf", "v": 2}',
    ]


def test_the_same_version_delivered_twice_collapses_when_merged(
    loaded: Stack,
) -> None:
    clickhouse("OPTIMIZE TABLE advisory_history FINAL", database=loaded.database)

    [row] = rows(
        "SELECT count() AS n FROM advisory_history "
        "WHERE osv_id = 'GHSA-2m34-jcjv-45xf' AND processor_version = 1 "
        "AND modified = '2026-01-01 00:00:00'",
        loaded,
    )
    assert int(row["n"]) == 1


def test_a_version_keeps_its_fields_and_where_it_was_read_from(loaded: Stack) -> None:
    [row] = rows(
        "SELECT * FROM advisory_history FINAL "
        "WHERE osv_id = 'GHSA-2m34-jcjv-45xf' AND modified = '2026-02-01 00:00:00'",
        loaded,
    )

    assert (row["summary"], row["schema_version"]) == ("XSS in Django", "1.7.3")
    assert row["withdrawn"] == "2026-02-01 00:00:00.000000"
    assert row["kafka_topic"] == loaded.processed_topic


def test_a_sparse_version_gets_empty_text_and_null_dates(loaded: Stack) -> None:
    [row] = rows("SELECT * FROM advisory_history FINAL WHERE osv_id = 'MAL-1'", loaded)

    assert (row["summary"], row["schema_version"]) == ("", "")
    assert (row["published"], row["withdrawn"]) == (None, None)

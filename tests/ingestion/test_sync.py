import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from ingestion.exceptions import FeedUnavailableError, NoBaselineError
from ingestion.feed import FeedEntry
from ingestion.models import IngestRun
from ingestion.osv_source import OsvSource
from ingestion.sync import FetchFailure, baseline_cursor, next_cursor, sync_ecosystem
from messaging.exceptions import PublishIncompleteError
from messaging.messages import IngestIssue, RawRecord
from tests.messaging.fakes import FakeProducer

pytestmark = pytest.mark.django_db


def at(hour: int, micro: int = 0) -> datetime:
    """A UTC time on a fixed day."""
    return datetime(2026, 12, 16, hour, 0, 0, micro, tzinfo=UTC)


def stamp(when: datetime) -> str:
    """A feed timestamp as OSV writes it."""
    return when.strftime("%Y-%m-%dT%H:%M:%S.%f") + "000Z"


def record_json(osv_id: str, modified: datetime) -> str:
    """A minimal OSV record with a modified time."""
    return json.dumps({"id": osv_id, "modified": modified.isoformat()})


def baseline(cursor: datetime) -> IngestRun:
    """A finished bootstrap, which a sync needs before it will run."""
    return IngestRun.objects.create(
        ecosystem="PyPI",
        mode=IngestRun.Mode.BULK,
        status=IngestRun.Status.SUCCEEDED,
        cursor_after=cursor,
    )


def bucket(
    changes: dict[str, datetime], missing: frozenset[str] = frozenset()
) -> Callable[[httpx.Request], httpx.Response]:
    """A fake OSV bucket: the feed lists `changes` newest first; `missing` 404."""
    ordered = sorted(changes.items(), key=lambda item: item[1], reverse=True)
    feed = "\n".join(f"{stamp(when)},{osv_id}" for osv_id, when in ordered) + "\n"

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("modified_id.csv"):
            return httpx.Response(200, text=feed)
        osv_id = path.rsplit("/", 1)[1].removesuffix(".json")
        if osv_id in missing or osv_id not in changes:
            return httpx.Response(404)
        return httpx.Response(200, text=record_json(osv_id, changes[osv_id]))

    return handler


def sync(
    handler: Callable[[httpx.Request], httpx.Response],
    producer: FakeProducer | None = None,
) -> tuple[IngestRun, FakeProducer]:
    """Run a sync against a fake bucket and a fake producer."""
    used = producer or FakeProducer()
    http = httpx.Client(
        base_url="https://osv.test", transport=httpx.MockTransport(handler)
    )

    def encode_raw(record: RawRecord) -> bytes:
        return record.model_dump_json().encode()

    def encode_issue(issue: IngestIssue) -> bytes:
        return issue.model_dump_json().encode()

    run = sync_ecosystem(
        "PyPI",
        osv=OsvSource(http=http),
        producer=used,
        serialise=encode_raw,
        serialise_issue=encode_issue,
    )
    return run, used


def sent(producer: FakeProducer, topic: str) -> list[dict[str, Any]]:
    """The decoded messages produced to one topic."""
    return [json.loads(m.value or b"{}") for m in producer.sent if m.topic == topic]


def test_a_sync_publishes_only_what_changed_since_the_cursor() -> None:
    baseline(at(3))
    handler = bucket({"NEW-2": at(6), "NEW-1": at(5), "OLD": at(2)})

    run, producer = sync(handler)

    assert [m["osv_id"] for m in sent(producer, "osv.raw.pypi")] == ["NEW-2", "NEW-1"]
    assert (run.mode, run.status, run.fetched, run.published) == (
        "sync",
        "succeeded",
        2,
        2,
    )


def test_the_cursor_becomes_the_newest_modified_published() -> None:
    baseline(at(3))

    run, _ = sync(bucket({"NEW-2": at(6), "NEW-1": at(5)}))

    assert run.cursor_after == at(6)
    assert baseline_cursor("PyPI") == at(6)


def test_records_say_where_they_came_from_and_which_run() -> None:
    baseline(at(3))

    run, producer = sync(bucket({"NEW-1": at(5)}))

    (message,) = sent(producer, "osv.raw.pypi")
    assert message["source"] == "https://osv.test/PyPI/NEW-1.json"
    assert message["ingest_run_id"] == run.pk
    assert run.source == "https://osv.test/PyPI/modified_id.csv"


def test_an_entry_exactly_at_the_cursor_is_fetched_again() -> None:
    baseline(at(3))

    _, producer = sync(bucket({"TIE": at(3), "OLD": at(2)}))

    assert [m["osv_id"] for m in sent(producer, "osv.raw.pypi")] == ["TIE"]


def test_with_nothing_new_the_run_succeeds_and_the_cursor_stays_put() -> None:
    baseline(at(3))

    run, producer = sync(bucket({"OLD": at(2)}))

    assert (run.status, run.fetched, run.cursor_after) == ("succeeded", 0, None)
    assert producer.sent == []
    assert baseline_cursor("PyPI") == at(3)


def test_a_sync_with_no_baseline_is_refused_and_leaves_no_run() -> None:
    with pytest.raises(NoBaselineError):
        sync(bucket({}))

    assert IngestRun.objects.count() == 0


def test_a_failed_baseline_run_is_not_a_baseline() -> None:
    IngestRun.objects.create(
        ecosystem="PyPI",
        mode="bulk",
        status=IngestRun.Status.FAILED,
        cursor_after=at(3),
    )

    with pytest.raises(NoBaselineError):
        sync(bucket({}))


def test_a_record_that_cannot_be_fetched_is_reported_and_the_rest_go_through() -> None:
    baseline(at(3))
    handler = bucket({"C": at(7), "B": at(6), "A": at(5)}, missing=frozenset({"B"}))

    run, producer = sync(handler)

    assert [m["osv_id"] for m in sent(producer, "osv.raw.pypi")] == ["C", "A"]
    (issue,) = sent(producer, "osv.issues")
    assert (issue["osv_id"], issue["reason"], issue["detail"]) == (
        "B",
        "fetch_error",
        "HTTP 404",
    )
    assert (issue["stage"], issue["ingest_run_id"]) == ("pypi-sync", run.pk)
    assert run.status == "succeeded"
    assert "1 not fetched" in run.error
    assert "B" in run.error


def test_the_cursor_stops_just_before_a_record_that_failed() -> None:
    baseline(at(3))

    run, _ = sync(bucket({"C": at(7), "B": at(6), "A": at(5)}, frozenset({"B"})))

    assert run.cursor_after == at(6) - timedelta(microseconds=1)


def test_the_next_sync_picks_up_the_record_that_failed() -> None:
    baseline(at(3))
    changes = {"C": at(7), "B": at(6), "A": at(5)}
    sync(bucket(changes, frozenset({"B"})))

    _, producer = sync(bucket(changes))

    # B again, and everything newer, which is harmless to repeat.
    assert [m["osv_id"] for m in sent(producer, "osv.raw.pypi")] == ["C", "B"]
    assert baseline_cursor("PyPI") == at(7)


def test_a_malformed_feed_line_is_an_issue_and_the_sync_continues() -> None:
    baseline(at(3))
    good = bucket({"NEW": at(6)})

    def handler(request: httpx.Request) -> httpx.Response:
        response = good(request)
        if request.url.path.endswith("modified_id.csv"):
            return httpx.Response(200, text="not a feed line\n" + response.text)
        return response

    run, producer = sync(handler)

    assert [m["osv_id"] for m in sent(producer, "osv.raw.pypi")] == ["NEW"]
    (issue,) = sent(producer, "osv.issues")
    assert issue["reason"] == "feed_line_malformed"
    assert "line 1" in issue["detail"]
    assert run.status == "succeeded"
    assert "1 malformed" in run.error


def test_a_feed_that_cannot_be_read_fails_the_run_with_no_cursor() -> None:
    baseline(at(3))

    with pytest.raises(FeedUnavailableError):
        sync(lambda request: httpx.Response(500))

    run = IngestRun.objects.get(mode="sync")
    assert (run.status, run.cursor_after) == ("failed", None)
    assert "FeedUnavailableError" in run.error
    assert baseline_cursor("PyPI") == at(3)


def test_a_record_kafka_would_not_confirm_fails_the_run() -> None:
    baseline(at(3))

    with pytest.raises(PublishIncompleteError):
        sync(bucket({"NEW": at(6)}), FakeProducer(fail_keys=frozenset({"NEW"})))

    run = IngestRun.objects.get(mode="sync")
    assert (run.status, run.cursor_after) == ("failed", None)


def test_an_issue_kafka_would_not_confirm_fails_the_run() -> None:
    baseline(at(3))
    handler = bucket({"B": at(6)}, missing=frozenset({"B"}))

    with pytest.raises(PublishIncompleteError):
        sync(handler, FakeProducer(fail_keys=frozenset({"B"})))

    assert IngestRun.objects.get(mode="sync").status == "failed"


def failure(hour: int) -> FetchFailure:
    """A fetch failure for a record that changed at this hour."""
    return FetchFailure(
        entry=FeedEntry(modified=at(hour), osv_id=f"X-{hour}"), reason="HTTP 404"
    )


def test_next_cursor_is_the_newest_when_nothing_failed() -> None:
    assert next_cursor(at(3), at(7), []) == at(7)


def test_next_cursor_is_none_when_nothing_was_published_or_failed() -> None:
    assert next_cursor(at(3), None, []) is None


def test_next_cursor_stops_before_the_oldest_failure() -> None:
    cursor = next_cursor(at(3), at(9), [failure(7), failure(5)])

    assert cursor == at(5) - timedelta(microseconds=1)


def test_next_cursor_uses_the_failure_when_nothing_was_published() -> None:
    cursor = next_cursor(at(3), None, [failure(5)])

    assert cursor == at(5) - timedelta(microseconds=1)


def test_next_cursor_never_moves_backwards() -> None:
    """A failure exactly at the old cursor would otherwise pull it back a tick."""
    assert next_cursor(at(5), None, [failure(5)]) == at(5)

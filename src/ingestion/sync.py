"""Incremental sync: fetch only the records OSV's change feed says changed."""

from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta

from loguru import logger
from pydantic import BaseModel, ConfigDict

from ingestion.exceptions import NoBaselineError, RecordFetchError
from ingestion.feed import FeedEntry, MalformedFeedLine, changed_since
from ingestion.models import IngestRun
from ingestion.osv_source import OsvSource
from ingestion.runs import complete_run, mark_failed, start_run
from ingestion.sources import to_raw_record
from messaging.exceptions import PublishIncompleteError
from messaging.kafka import ProducerLike, issues_topic, raw_topic
from messaging.messages import IngestIssue, RawRecord
from messaging.publish import Outbound, PublishOutcome, publish_records, send_and_flush


class FetchFailure(BaseModel):
    """A record the feed listed but we couldn't fetch, and why."""

    model_config = ConfigDict(frozen=True)

    entry: FeedEntry
    reason: str


class SyncProblems(BaseModel):
    """Per-item problems collected while the run carries on; lists are appended to."""

    failures: list[FetchFailure] = []
    malformed: list[MalformedFeedLine] = []


def baseline_cursor(ecosystem: str) -> datetime:
    """The last successful run's cursor: where this sync starts reading the feed."""
    run = (
        IngestRun.objects.filter(
            ecosystem=ecosystem,
            status=IngestRun.Status.SUCCEEDED,
            cursor_after__isnull=False,
        )
        .order_by("-id")
        .first()
    )
    if run is None or run.cursor_after is None:
        raise NoBaselineError()
    return run.cursor_after


def next_cursor(
    previous: datetime, newest: datetime | None, failures: list[FetchFailure]
) -> datetime | None:
    """Move the cursor to the newest record seen, never past one we failed to get."""
    if failures:
        # Stop just before the oldest failure, so the next sync lists it again.
        ceiling = min(f.entry.modified for f in failures) - timedelta(microseconds=1)
        newest = ceiling if newest is None else min(newest, ceiling)
    # A held-back cursor must not slip behind where the last run left it.
    return None if newest is None else max(previous, newest)


def _records(
    osv: OsvSource,
    ecosystem: str,
    entries: Iterator[FeedEntry | MalformedFeedLine],
    run: IngestRun,
    problems: SyncProblems,
) -> Iterator[RawRecord]:
    """Fetch each listed record lazily; per-item problems are collected, not raised."""
    fetched_at = datetime.now(UTC)
    for entry in entries:
        if isinstance(entry, MalformedFeedLine):
            problems.malformed.append(entry)
            continue
        try:
            payload = osv.fetch_record(ecosystem, entry.osv_id)
        except RecordFetchError as exc:
            problems.failures.append(FetchFailure(entry=entry, reason=exc.reason))
            continue
        yield to_raw_record(
            f"{entry.osv_id}.json",
            payload,
            ecosystem=ecosystem,
            source=osv.record_url(ecosystem, entry.osv_id),
            run_id=run.pk,
            fetched_at=fetched_at,
        )


def _issue(
    ecosystem: str, run: IngestRun, osv_id: str, reason: str, detail: str
) -> IngestIssue:
    """One caveat the sync noticed, pointing back at the run."""
    return IngestIssue(
        osv_id=osv_id,
        ecosystem=ecosystem,
        stage=f"{ecosystem.lower()}-sync",
        reason=reason,
        detail=detail,
        occurred_at=datetime.now(UTC),
        ingest_run_id=run.pk,
    )


def _issues(
    ecosystem: str, run: IngestRun, problems: SyncProblems
) -> list[IngestIssue]:
    """Turn collected problems into issues for osv.issues."""
    failed = [
        _issue(ecosystem, run, f.entry.osv_id, "fetch_error", f.reason)
        for f in problems.failures
    ]
    malformed = [
        _issue(
            ecosystem,
            run,
            line.osv_id,
            "feed_line_malformed",
            f"line {line.number}: {line.reason}: {line.text[:200]}",
        )
        for line in problems.malformed
    ]
    return failed + malformed


def _publish_issues(
    issues: list[IngestIssue],
    producer: ProducerLike,
    serialise_issue: Callable[[IngestIssue], bytes],
) -> bool:
    """Send the issues in one flush; True if Kafka confirmed every one."""
    outbound = [
        Outbound(topic=issues_topic(), key=i.osv_id, value=serialise_issue(i))
        for i in issues
    ]
    return send_and_flush(outbound, producer=producer).complete


def _note_problems(run: IngestRun, problems: SyncProblems) -> None:
    """Record on the run what was skipped, so the admin shows it."""
    if not problems.failures and not problems.malformed:
        return
    ids = ", ".join(f.entry.osv_id for f in problems.failures[:10])
    run.error = (
        f"{len(problems.failures)} not fetched (will be retried next sync): {ids}; "
        f"{len(problems.malformed)} malformed feed lines"
    )[:500]
    run.save()
    logger.warning("run {}: {}", run.pk, run.error)


def _finish(
    run: IngestRun,
    outcome: PublishOutcome,
    previous: datetime,
    problems: SyncProblems,
) -> IngestRun:
    """Complete the run with a cursor that stops short of any failed record."""
    cursor = next_cursor(previous, outcome.newest_modified, problems.failures)
    run = complete_run(run, outcome.model_copy(update={"newest_modified": cursor}))
    _note_problems(run, problems)
    return run


def _publish(
    run: IngestRun,
    ecosystem: str,
    *,
    osv: OsvSource,
    previous: datetime,
    producer: ProducerLike,
    serialise: Callable[[RawRecord], bytes],
    serialise_issue: Callable[[IngestIssue], bytes],
    problems: SyncProblems,
) -> PublishOutcome:
    """Publish the changed records, then the issues about what we couldn't."""
    entries = changed_since(osv.feed_lines(ecosystem), previous)
    outcome = publish_records(
        _records(osv, ecosystem, entries, run, problems),
        producer=producer,
        topic=raw_topic(ecosystem),
        serialise=serialise,
    )
    issues = _issues(ecosystem, run, problems)
    if not _publish_issues(issues, producer, serialise_issue):
        raise PublishIncompleteError()
    return outcome


def sync_ecosystem(
    ecosystem: str,
    *,
    osv: OsvSource,
    producer: ProducerLike,
    serialise: Callable[[RawRecord], bytes],
    serialise_issue: Callable[[IngestIssue], bytes],
) -> IngestRun:
    """Publish what changed since the last successful run, holding back on failures."""
    previous = baseline_cursor(ecosystem)
    run = start_run(ecosystem, IngestRun.Mode.SYNC, osv.feed_url(ecosystem))
    problems = SyncProblems()
    try:
        outcome = _publish(
            run,
            ecosystem,
            osv=osv,
            previous=previous,
            producer=producer,
            serialise=serialise,
            serialise_issue=serialise_issue,
            problems=problems,
        )
    except Exception as exc:
        mark_failed(run, repr(exc))
        raise
    return _finish(run, outcome, previous, problems)

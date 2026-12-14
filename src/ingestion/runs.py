from collections.abc import Callable
from pathlib import Path

from django.utils import timezone
from loguru import logger

from ingestion.exceptions import BaselineExistsError, PublishIncompleteError
from ingestion.kafka import ProducerLike, raw_topic
from ingestion.models import IngestRun
from ingestion.publish import PublishOutcome, publish_records
from ingestion.sources import read_zip_records
from osv_pipeline.messages import RawRecord


def has_baseline(ecosystem: str) -> bool:
    """A baseline is any successful run that left a cursor to sync from."""
    return IngestRun.objects.filter(
        ecosystem=ecosystem,
        status=IngestRun.Status.SUCCEEDED,
        cursor_after__isnull=False,
    ).exists()


def start_run(ecosystem: str, mode: str, source: str) -> IngestRun:
    """Record the run before any work, so a crash still leaves a trace."""
    run = IngestRun.objects.create(ecosystem=ecosystem, mode=mode, source=source)
    logger.info("run {} started: {} {} from {}", run.pk, ecosystem, mode, source)
    return run


def mark_failed(run: IngestRun, error: str) -> None:
    """Close a run as failed; its cursor stays empty so the next sync ignores it."""
    run.status = IngestRun.Status.FAILED
    run.finished_at = timezone.now()
    run.error = error
    run.save()
    logger.error("run {} failed: {}", run.pk, error)


def _describe_shortfall(outcome: PublishOutcome) -> str:
    """Explain an incomplete publish in the run's error field."""
    return (
        f"{outcome.failed} failed and {outcome.undelivered} undelivered of "
        f"{outcome.fetched}; first error: {outcome.first_error or 'none'}"
    )


def complete_run(run: IngestRun, outcome: PublishOutcome) -> IngestRun:
    """Succeed and set the cursor only if Kafka confirmed every record."""
    run.fetched, run.published = outcome.fetched, outcome.published
    if not outcome.complete:
        mark_failed(run, _describe_shortfall(outcome))
        raise PublishIncompleteError()
    run.status = IngestRun.Status.SUCCEEDED
    run.finished_at = timezone.now()
    run.cursor_after = outcome.newest_modified
    run.save()
    logger.info("run {} published {} records", run.pk, run.published)
    return run


def ingest_zip(
    zip_path: Path,
    *,
    ecosystem: str,
    producer: ProducerLike,
    serialise: Callable[[RawRecord], bytes],
) -> IngestRun:
    """Bootstrap an ecosystem's raw topic from a local export zip."""
    # Republishing an old export over newer synced data would regress the topic.
    if has_baseline(ecosystem):
        raise BaselineExistsError()
    run = start_run(ecosystem, IngestRun.Mode.BULK, str(zip_path))
    try:
        outcome = publish_records(
            read_zip_records(zip_path, ecosystem=ecosystem, run_id=run.pk),
            producer=producer,
            topic=raw_topic(ecosystem),
            serialise=serialise,
        )
    except Exception as exc:
        mark_failed(run, repr(exc))
        raise
    return complete_run(run, outcome)

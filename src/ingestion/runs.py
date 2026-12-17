from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import BadZipFile

from django.utils import timezone
from loguru import logger

from ingestion.exceptions import BaselineExistsError, ExportDownloadError
from ingestion.models import IngestRun
from ingestion.osv_source import OsvSource
from ingestion.sources import read_zip_records
from messaging.exceptions import PublishIncompleteError
from messaging.kafka import ProducerLike, raw_topic
from messaging.messages import RawRecord
from messaging.publish import PublishOutcome, publish_records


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
        f"{outcome.report.failed} failed and {outcome.report.undelivered} "
        f"undelivered of {outcome.fetched}; "
        f"first error: {outcome.report.first_error or 'none'}"
    )


def complete_run(run: IngestRun, outcome: PublishOutcome) -> IngestRun:
    """Succeed and set the cursor only if Kafka confirmed every record."""
    run.fetched, run.published = outcome.fetched, outcome.report.published
    if not outcome.complete:
        mark_failed(run, _describe_shortfall(outcome))
        raise PublishIncompleteError()
    run.status = IngestRun.Status.SUCCEEDED
    run.finished_at = timezone.now()
    run.cursor_after = outcome.newest_modified
    run.save()
    logger.info("run {} published {} records", run.pk, run.published)
    return run


def _bootstrap(
    ecosystem: str,
    source: str,
    *,
    producer: ProducerLike,
    serialise: Callable[[RawRecord], bytes],
    open_records: Callable[[IngestRun], Iterable[RawRecord]],
) -> IngestRun:
    """Publish a full export as a bulk run; both the zip and the download use this."""
    # Republishing an old export over newer synced data would regress the topic.
    if has_baseline(ecosystem):
        raise BaselineExistsError()
    run = start_run(ecosystem, IngestRun.Mode.BULK, source)
    try:
        outcome = publish_records(
            open_records(run),
            producer=producer,
            topic=raw_topic(ecosystem),
            serialise=serialise,
        )
    except Exception as exc:
        mark_failed(run, repr(exc))
        raise
    return complete_run(run, outcome)


def ingest_zip(
    zip_path: Path,
    *,
    ecosystem: str,
    producer: ProducerLike,
    serialise: Callable[[RawRecord], bytes],
) -> IngestRun:
    """Bootstrap an ecosystem's raw topic from a local export zip."""
    return _bootstrap(
        ecosystem,
        str(zip_path),
        producer=producer,
        serialise=serialise,
        open_records=lambda run: read_zip_records(
            zip_path, ecosystem=ecosystem, run_id=run.pk
        ),
    )


def _downloaded_records(
    osv: OsvSource, ecosystem: str, run: IngestRun
) -> Iterator[RawRecord]:
    """Download the export to a temp file, stream its records, then delete it."""
    with TemporaryDirectory() as workdir:
        zip_path = Path(workdir) / "all.zip"
        osv.download_export(ecosystem, zip_path)
        try:
            yield from read_zip_records(
                zip_path,
                ecosystem=ecosystem,
                run_id=run.pk,
                source=osv.export_url(ecosystem),
            )
        # The right length but not a zip is a broken download too, not a new kind of
        # failure: keep it in the InfrastructureError category the command handles.
        except BadZipFile as exc:
            raise ExportDownloadError() from exc


def ingest_download(
    *,
    ecosystem: str,
    osv: OsvSource,
    producer: ProducerLike,
    serialise: Callable[[RawRecord], bytes],
) -> IngestRun:
    """Bootstrap from OSV's export zip, downloaded for this run."""
    return _bootstrap(
        ecosystem,
        osv.export_url(ecosystem),
        producer=producer,
        serialise=serialise,
        open_records=lambda run: _downloaded_records(osv, ecosystem, run),
    )

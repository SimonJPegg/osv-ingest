"""Real wiring for the fetch jobs: the only place that builds their Kafka clients."""

from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path

from django.conf import settings
from django.core.management.base import CommandError

from ingestion.exceptions import (
    IngestAlreadyRunningError,
)
from ingestion.locks import ecosystem_lock
from ingestion.models import IngestRun
from ingestion.osv_source import OsvSource, build_osv_http
from ingestion.runs import ingest_download, ingest_zip
from ingestion.sync import sync_ecosystem
from messaging.avro import avro_serialiser, load_schema, registry_client
from messaging.kafka import issues_topic, make_producer, raw_topic
from messaging.messages import RawRecord
from osv_errors import InfrastructureError, StateError


def run_zip_ingest(ecosystem: str, zip_path: Path) -> IngestRun:
    """Wire real Kafka and registry clients into a zip bootstrap for one ecosystem."""
    serialise = avro_serialiser(
        registry_client(), load_schema("raw_record/v1"), raw_topic(ecosystem)
    )
    try:
        return ingest_zip(
            zip_path,
            ecosystem=ecosystem,
            producer=make_producer("osv-ingest"),
            serialise=serialise,
        )
    except (StateError, InfrastructureError) as exc:
        # CommandError makes manage.py print the message and exit 1, no traceback.
        raise CommandError(str(exc)) from exc


@contextmanager
def osv_source() -> Generator[OsvSource]:
    """OSV's bucket as an OsvSource from settings, closed when the job is done."""
    http = build_osv_http(settings.OSV_BASE_URL, settings.OSV_TIMEOUT_SECONDS)
    try:
        yield OsvSource(http=http)
    finally:
        http.close()


def _raw_serialiser(ecosystem: str) -> Callable[[RawRecord], bytes]:
    """The registry-framed Avro encoder for one ecosystem's raw topic."""
    return avro_serialiser(
        registry_client(), load_schema("raw_record/v1"), raw_topic(ecosystem)
    )


def run_download_ingest(ecosystem: str) -> IngestRun:
    """Bootstrap an ecosystem from OSV's export zip, downloaded for this run."""
    try:
        with osv_source() as osv:
            return ingest_download(
                ecosystem=ecosystem,
                osv=osv,
                producer=make_producer("osv-ingest"),
                serialise=_raw_serialiser(ecosystem),
            )
    except (StateError, InfrastructureError) as exc:
        raise CommandError(str(exc)) from exc


def run_sync_job(ecosystem: str) -> IngestRun:
    """The sync job with real clients wired in; failures propagate as themselves."""
    registry = registry_client()
    with osv_source() as osv:
        return sync_ecosystem(
            ecosystem,
            osv=osv,
            producer=make_producer("osv-ingest"),
            serialise=_raw_serialiser(ecosystem),
            serialise_issue=avro_serialiser(
                registry, load_schema("ingest_issue/v1"), issues_topic()
            ),
        )


def _sync_unless_running(ecosystem: str) -> IngestRun:
    """Sync under the ecosystem's lock, or refuse if another ingest holds it."""
    with ecosystem_lock(ecosystem) as acquired:
        if not acquired:
            raise IngestAlreadyRunningError(ecosystem)
        return run_sync_job(ecosystem)


def run_sync(ecosystem: str) -> IngestRun:
    """The command's `run_sync_job`: locked, and errors become CommandError."""
    try:
        return _sync_unless_running(ecosystem)
    except (StateError, InfrastructureError) as exc:
        raise CommandError(str(exc)) from exc

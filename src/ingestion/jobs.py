"""Real wiring: the only module that builds Kafka clients and registry codecs."""

from collections.abc import Callable, Generator
from contextlib import contextmanager
from functools import partial
from pathlib import Path

from confluent_kafka import Consumer, Message
from confluent_kafka.schema_registry import SchemaRegistryClient
from django.conf import settings
from django.core.management.base import CommandError
from django.db import close_old_connections

from ingestion.avro import (
    avro_deserialiser,
    avro_serialiser,
    load_schema,
    registry_client,
)
from ingestion.exceptions import (
    BaselineExistsError,
    ExportDownloadError,
    FeedUnavailableError,
    IngestAlreadyRunningError,
    NoBaselineError,
    PublishIncompleteError,
)
from ingestion.kafka import (
    dlq_topic,
    issues_topic,
    make_consumer,
    make_producer,
    processed_topic,
    raw_topic,
)
from ingestion.locks import ecosystem_lock
from ingestion.loop import run_until_stopped
from ingestion.models import IngestRun
from ingestion.osv_schemas import load_validators
from ingestion.osv_source import OsvSource, build_osv_http
from ingestion.pipeline_metrics import measured, serve_metrics
from ingestion.processor import (
    BatchOutcome,
    ProcessorCodecs,
    process_batch,
    processor_stage,
)
from ingestion.runs import ingest_download, ingest_zip
from ingestion.sink import SinkCodecs, SinkOutcome, sink_batch, sink_group, sink_stage
from ingestion.sync import sync_ecosystem
from osv_pipeline.messages import DeadLetter, ProcessedAdvisory, RawRecord
from osv_pipeline.process import ProcessorSpec
from osv_pipeline.schema_validation import validate_schema

type BatchHandler = Callable[[list[Message]], object]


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
    except BaselineExistsError as exc:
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
    except (BaselineExistsError, ExportDownloadError, PublishIncompleteError) as exc:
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
    except (
        IngestAlreadyRunningError,
        NoBaselineError,
        FeedUnavailableError,
        PublishIncompleteError,
    ) as exc:
        raise CommandError(str(exc)) from exc


def _dead_letter_writer(
    registry: SchemaRegistryClient,
) -> Callable[[DeadLetter], bytes]:
    """Every stage encodes dead letters the same way."""
    return avro_serialiser(registry, load_schema("dead_letter/v1"), dlq_topic())


def _run_consumer(
    group_id: str,
    topic: str,
    build_handler: Callable[[Consumer], BatchHandler],
    should_stop: Callable[[], bool],
) -> None:
    """Subscribe one consumer group to one topic and feed batches until stopped."""
    consumer = make_consumer(group_id)
    handle_batch = build_handler(consumer)
    consumer.subscribe([topic])
    try:
        run_until_stopped(consumer, handle_batch, should_stop)
    finally:
        # Leave the group now, so partitions are reassigned without waiting for
        # the session timeout. Commits only ever happen in the batch handlers.
        consumer.close()


def processor_group(spec: ProcessorSpec) -> str:
    """Consumer group per ecosystem processor; resetting it replays that raw topic."""
    return f"osv-processor-{spec.ecosystem.lower()}"


def _processor_handler(spec: ProcessorSpec, consumer: Consumer) -> BatchHandler:
    """Bind real codecs and a producer to process_batch for one ecosystem."""
    registry = registry_client()
    codecs = ProcessorCodecs(
        read_raw=avro_deserialiser(registry, RawRecord, raw_topic(spec.ecosystem)),
        # The files are read once here; validate_schema itself does no I/O.
        check_schema=partial(validate_schema, validators=load_validators()),
        write_processed=avro_serialiser(
            registry, load_schema("processed_advisory/v1"), processed_topic()
        ),
        write_issue=avro_serialiser(
            registry, load_schema("ingest_issue/v1"), issues_topic()
        ),
        write_dead_letter=_dead_letter_writer(registry),
    )
    return measured(
        processor_stage(spec),
        partial(
            process_batch,
            consumer=consumer,
            producer=make_producer(processor_group(spec)),
            codecs=codecs,
            spec=spec,
        ),
    )


def run_processor_job(spec: ProcessorSpec, should_stop: Callable[[], bool]) -> None:
    """Run an ecosystem's processor against real Kafka until asked to stop."""
    serve_metrics(settings.PIPELINE_METRICS_PORT, processor_stage(spec), BatchOutcome)
    _run_consumer(
        processor_group(spec),
        raw_topic(spec.ecosystem),
        partial(_processor_handler, spec),
        should_stop,
    )


def _with_fresh_connection(handle_batch: BatchHandler) -> BatchHandler:
    """Let Django drop a dead or expired DB connection before each batch."""

    # Web requests get this from Django's request signals; a loop never does.
    # Kept out of sink_batch because inside a test's transaction it would close it.
    def handle(messages: list[Message]) -> object:
        close_old_connections()
        return handle_batch(messages)

    return handle


def _sink_handler(consumer: Consumer) -> BatchHandler:
    """Bind real codecs and a producer to sink_batch."""
    registry = registry_client()
    codecs = SinkCodecs(
        read_processed=avro_deserialiser(
            registry, ProcessedAdvisory, processed_topic()
        ),
        write_dead_letter=_dead_letter_writer(registry),
    )
    return _with_fresh_connection(
        measured(
            sink_stage(),
            partial(
                sink_batch,
                consumer=consumer,
                producer=make_producer(sink_group()),
                codecs=codecs,
            ),
        )
    )


def run_sink_job(should_stop: Callable[[], bool]) -> None:
    """Run the Postgres sink against real Kafka until asked to stop."""
    serve_metrics(settings.PIPELINE_METRICS_PORT, sink_stage(), SinkOutcome)
    _run_consumer(sink_group(), processed_topic(), _sink_handler, should_stop)

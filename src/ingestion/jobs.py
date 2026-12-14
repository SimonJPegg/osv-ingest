from collections.abc import Callable
from functools import partial
from pathlib import Path

from confluent_kafka import Message
from confluent_kafka.schema_registry import SchemaRegistryClient
from django.core.management.base import CommandError

from ingestion.avro import (
    avro_deserialiser,
    avro_serialiser,
    load_schema,
    registry_client,
)
from ingestion.exceptions import BaselineExistsError
from ingestion.kafka import (
    ConsumerLike,
    dlq_topic,
    make_consumer,
    make_producer,
    processed_topic,
    raw_topic,
)
from ingestion.loop import run_until_stopped
from ingestion.models import IngestRun
from ingestion.processor import BatchOutcome, ProcessorCodecs, process_batch
from ingestion.runs import ingest_zip
from osv_pipeline.messages import RawRecord
from osv_pipeline.process import ProcessorSpec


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


def processor_group(spec: ProcessorSpec) -> str:
    """Consumer group per ecosystem processor; resetting it replays that raw topic."""
    return f"osv-processor-{spec.ecosystem.lower()}"


def _batch_handler(
    spec: ProcessorSpec, consumer: ConsumerLike, registry: SchemaRegistryClient
) -> Callable[[list[Message]], BatchOutcome]:
    """Bind real codecs and a producer to process_batch for one ecosystem."""
    codecs = ProcessorCodecs(
        read_raw=avro_deserialiser(registry, RawRecord, raw_topic(spec.ecosystem)),
        write_processed=avro_serialiser(
            registry, load_schema("processed_advisory/v1"), processed_topic()
        ),
        write_dead_letter=avro_serialiser(
            registry, load_schema("dead_letter/v1"), dlq_topic()
        ),
    )
    return partial(
        process_batch,
        consumer=consumer,
        producer=make_producer(processor_group(spec)),
        codecs=codecs,
        spec=spec,
    )


def run_processor_job(spec: ProcessorSpec, should_stop: Callable[[], bool]) -> None:
    """Run an ecosystem's processor against real Kafka until asked to stop."""
    consumer = make_consumer(processor_group(spec))
    handle_batch = _batch_handler(spec, consumer, registry_client())
    consumer.subscribe([raw_topic(spec.ecosystem)])
    try:
        run_until_stopped(consumer, handle_batch, should_stop)
    finally:
        # Leave the group now, so partitions are reassigned without waiting for
        # the session timeout. Commits only ever happen in process_batch.
        consumer.close()

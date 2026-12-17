"""Real wiring for the processor and the sink: builds their Kafka clients and codecs."""

from collections.abc import Callable
from functools import partial

from confluent_kafka import Consumer, Message
from confluent_kafka.schema_registry import SchemaRegistryClient
from django.conf import settings
from django.db import close_old_connections

from messaging.avro import (
    avro_deserialiser,
    avro_serialiser,
    load_schema,
    registry_client,
)
from messaging.kafka import (
    dlq_topic,
    issues_topic,
    make_consumer,
    make_producer,
    processed_topic,
    raw_topic,
)
from messaging.messages import DeadLetter, ProcessedAdvisory, RawRecord
from stages.loop import run_until_stopped
from stages.metrics import measured, serve_metrics
from stages.osv_schemas import load_validators
from stages.processing.process import ProcessorSpec
from stages.processing.schema_validation import validate_schema
from stages.processor import (
    BatchOutcome,
    ProcessorCodecs,
    process_batch,
    processor_stage,
)
from stages.sink import SinkCodecs, SinkOutcome, sink_batch, sink_group, sink_stage

type BatchHandler = Callable[[list[Message]], object]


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

from collections.abc import Iterable, Mapping
from concurrent.futures import Future

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from django.conf import settings
from loguru import logger

from messaging.avro import load_schema
from messaging.kafka import TopicSpec, value_subject


def _new_topic(spec: TopicSpec) -> NewTopic:
    """Translate our spec into the admin client's request type."""
    return NewTopic(
        spec.name,
        num_partitions=spec.partitions,
        replication_factor=settings.KAFKA_REPLICATION_FACTOR,
        config=dict(spec.config),
    )


def _await_topic(name: str, future: Future[None]) -> None:
    """Treat an existing topic as done; any other failure is fatal."""
    try:
        future.result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
        # Create-if-missing only: an existing topic's config is not reconciled.
        logger.info("topic {} already exists; left unchanged", name)
        return
    logger.info("created topic {}", name)


def create_topics(admin: AdminClient, specs: Iterable[TopicSpec]) -> None:
    """Create every missing topic; safe to run repeatedly."""
    futures: Mapping[str, Future[None]] = admin.create_topics(
        [_new_topic(spec) for spec in specs]
    )
    for name, future in futures.items():
        _await_topic(name, future)


def configure_subjects(
    registry: SchemaRegistryClient, specs: Iterable[TopicSpec]
) -> None:
    """Check every version against all earlier ones, then register current schemas."""
    for spec in specs:
        subject = value_subject(spec.name)
        # BACKWARD_TRANSITIVE: replaying a compacted topic reads every past version.
        registry.set_compatibility(subject_name=subject, level="BACKWARD_TRANSITIVE")
        if spec.value_schema is None:
            continue
        schema_id = registry.register_schema(
            subject, Schema(load_schema(spec.value_schema), "AVRO")
        )
        logger.info("subject {} uses schema id {}", subject, schema_id)

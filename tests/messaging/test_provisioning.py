from concurrent.futures import Future
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException
from django.test import override_settings

from messaging.avro import load_schema
from messaging.exceptions import SchemaNotFoundError
from messaging.kafka import TopicSpec, topic_specs
from messaging.provisioning import configure_subjects, create_topics


def settled(error: KafkaError | None = None) -> Future[None]:
    """A future already resolved the way the admin client's would be."""
    future: Future[None] = Future()
    if error is None:
        future.set_result(None)
    else:
        future.set_exception(KafkaException(error))
    return future


class FakeAdmin:
    """Records requested topics and answers each with a preset outcome."""

    def __init__(self, errors: dict[str, KafkaError]) -> None:
        self.errors = errors
        self.requested: list[Any] = []

    def create_topics(self, topics: list[Any]) -> dict[str, Future[None]]:
        self.requested = topics
        return {t.topic: settled(self.errors.get(t.topic)) for t in topics}


class FakeRegistry:
    """Records compatibility and registration calls."""

    def __init__(self) -> None:
        self.compatibility: dict[str, str] = {}
        self.registered: list[str] = []

    def set_compatibility(self, subject_name: str, level: str) -> str:
        self.compatibility[subject_name] = level
        return level

    def register_schema(self, subject: str, schema: Any) -> int:
        self.registered.append(subject)
        return len(self.registered)


def test_topics_are_requested_with_their_config() -> None:
    """Raw and processed compact; issues expire, since Postgres keeps them."""
    admin = FakeAdmin({})

    create_topics(admin, topic_specs())  # type: ignore[arg-type]

    configs = {t.topic: t.config["cleanup.policy"] for t in admin.requested}
    assert configs == {
        "osv.raw.pypi": "compact",
        "osv.processed": "compact",
        "osv.issues": "delete",
        "osv.dlq": "delete",
    }
    assert {t.num_partitions for t in admin.requested} == {3}


def test_an_existing_topic_is_not_an_error() -> None:
    """ensure_topics must be safe to run on every deploy."""
    exists = KafkaError(KafkaError.TOPIC_ALREADY_EXISTS)

    create_topics(FakeAdmin({"osv.processed": exists}), topic_specs())  # type: ignore[arg-type]


def test_any_other_admin_error_is_raised() -> None:
    """A broker refusing to create a topic must stop provisioning."""
    refused = KafkaError(KafkaError.POLICY_VIOLATION)

    with pytest.raises(KafkaException):
        create_topics(FakeAdmin({"osv.issues": refused}), topic_specs())  # type: ignore[arg-type]


def test_every_subject_checks_all_past_versions() -> None:
    """Every topic subject is locked to BACKWARD_TRANSITIVE and has its schema."""
    registry = FakeRegistry()

    configure_subjects(registry, topic_specs())  # type: ignore[arg-type]

    assert registry.compatibility == {
        "osv.raw.pypi-value": "BACKWARD_TRANSITIVE",
        "osv.processed-value": "BACKWARD_TRANSITIVE",
        "osv.issues-value": "BACKWARD_TRANSITIVE",
        "osv.dlq-value": "BACKWARD_TRANSITIVE",
    }
    assert registry.registered == [
        "osv.raw.pypi-value",
        "osv.processed-value",
        "osv.issues-value",
        "osv.dlq-value",
    ]


def test_the_raw_schema_loads_from_the_schemas_dir() -> None:
    """The contract file ships where settings say it does."""
    assert '"name": "RawRecord"' in load_schema("raw_record/v1")


def test_a_missing_schema_file_raises() -> None:
    """A typo'd schema reference fails loudly at provisioning time."""
    registry = FakeRegistry()
    spec = TopicSpec(name="osv.x", config={}, value_schema="nope/v1")

    with pytest.raises(SchemaNotFoundError):
        configure_subjects(registry, [spec])  # type: ignore[arg-type]


@override_settings(AVRO_SCHEMAS_DIR="/nonexistent")
def test_a_missing_schemas_dir_raises() -> None:
    """A container built without schemas/ fails at the first load, not silently."""
    with pytest.raises(SchemaNotFoundError):
        load_schema("raw_record/v1")

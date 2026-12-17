import pytest
from confluent_kafka import Message
from prometheus_client import REGISTRY

from ingestion.exceptions import PublishIncompleteError
from ingestion.pipeline_metrics import (
    measured,
    register_stage,
    results_of,
)
from ingestion.processor import BatchOutcome
from ingestion.sink import SinkOutcome


def value(name: str, **labels: str) -> float | None:
    """One series' current value, or None if it doesn't exist yet."""
    return REGISTRY.get_sample_value(name, labels)


def test_results_are_the_outcome_fields_without_consumed() -> None:
    assert results_of(BatchOutcome) == ("processed", "issues", "dead_lettered")
    assert results_of(SinkOutcome) == (
        "created",
        "updated",
        "unchanged",
        "stale",
        "dead_lettered",
    )


def test_registering_a_stage_creates_every_series_at_zero() -> None:
    register_stage("test-register", SinkOutcome)

    assert value("osv_pipeline_batches_total", stage="test-register") == 0
    assert value("osv_pipeline_consumed_messages_total", stage="test-register") == 0
    for result in results_of(SinkOutcome):
        assert (
            value("osv_pipeline_results_total", stage="test-register", result=result)
            == 0
        )


def test_a_processor_batch_adds_its_counts_under_its_stage() -> None:
    handle = measured(
        "test-processor",
        lambda messages: BatchOutcome(
            consumed=5, processed=3, issues=2, dead_lettered=1
        ),
    )

    outcome = handle([])

    assert outcome == BatchOutcome(consumed=5, processed=3, issues=2, dead_lettered=1)
    assert value("osv_pipeline_batches_total", stage="test-processor") == 1
    assert value("osv_pipeline_consumed_messages_total", stage="test-processor") == 5
    assert (
        value("osv_pipeline_results_total", stage="test-processor", result="issues")
        == 2
    )
    assert (
        value(
            "osv_pipeline_results_total", stage="test-processor", result="dead_lettered"
        )
        == 1
    )
    assert value("osv_pipeline_batch_seconds_count", stage="test-processor") == 1


def test_counts_accumulate_across_batches() -> None:
    handle = measured(
        "test-sink",
        lambda messages: SinkOutcome(
            consumed=4, created=1, updated=1, unchanged=1, stale=0, dead_lettered=1
        ),
    )

    handle([])
    handle([])

    assert value("osv_pipeline_batches_total", stage="test-sink") == 2
    assert value("osv_pipeline_consumed_messages_total", stage="test-sink") == 8
    assert value("osv_pipeline_results_total", stage="test-sink", result="created") == 2


def test_a_batch_that_fails_counts_nothing_and_the_error_propagates() -> None:
    def failing(messages: list[Message]) -> BatchOutcome:
        raise PublishIncompleteError()

    register_stage("test-failing", BatchOutcome)

    with pytest.raises(PublishIncompleteError):
        measured("test-failing", failing)([])

    assert value("osv_pipeline_batches_total", stage="test-failing") == 0
    assert value("osv_pipeline_batch_seconds_count", stage="test-failing") == 0

"""Prometheus metrics for the long-running stages (processor and sink)."""

from collections.abc import Callable
from time import perf_counter

from confluent_kafka import Message
from prometheus_client import Counter, Histogram, start_http_server
from pydantic import BaseModel

# Module level because Prometheus refuses a second metric of the same name. Labels
# carry the stage and the kind of result only, never an OSV ID, so cardinality is fixed.
BATCHES = Counter(
    "osv_pipeline_batches_total", "Batches handled and committed.", ["stage"]
)
CONSUMED = Counter(
    "osv_pipeline_consumed_messages_total", "Messages read from Kafka.", ["stage"]
)
RESULTS = Counter(
    "osv_pipeline_results_total",
    "What a stage did: the fields of its batch outcome. 'issues' counts caveats "
    "published, so it is not a share of the consumed messages.",
    ["stage", "result"],
)
BATCH_SECONDS = Histogram(
    "osv_pipeline_batch_seconds",
    "Time to handle one batch, from the poll's result to the Kafka commit.",
    ["stage"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)

# `consumed` is its own counter; every other field of an outcome is a `result`.
CONSUMED_FIELD = "consumed"


def results_of(outcome_type: type[BaseModel]) -> tuple[str, ...]:
    """The result names a stage can report, taken from its outcome model."""
    return tuple(name for name in outcome_type.model_fields if name != CONSUMED_FIELD)


def register_stage(stage: str, outcome_type: type[BaseModel]) -> None:
    """Create every series at zero, so the first batch shows as an increase."""
    BATCHES.labels(stage)
    CONSUMED.labels(stage)
    BATCH_SECONDS.labels(stage)
    for result in results_of(outcome_type):
        RESULTS.labels(stage, result)


def record_batch(stage: str, outcome: BaseModel, seconds: float) -> None:
    """Add one finished batch's counts."""
    counts = outcome.model_dump()
    BATCHES.labels(stage).inc()
    CONSUMED.labels(stage).inc(counts.pop(CONSUMED_FIELD))
    BATCH_SECONDS.labels(stage).observe(seconds)
    for result, count in counts.items():
        RESULTS.labels(stage, result).inc(count)


def measured(
    stage: str, handle_batch: Callable[[list[Message]], BaseModel]
) -> Callable[[list[Message]], BaseModel]:
    """Time a batch handler and count its outcome; a failed batch counts nothing."""

    def handle(messages: list[Message]) -> BaseModel:
        started = perf_counter()
        outcome = handle_batch(messages)
        record_batch(stage, outcome, perf_counter() - started)
        return outcome

    return handle


def serve_metrics(port: int, stage: str, outcome_type: type[BaseModel]) -> None:
    """Start the /metrics listener in a background thread, with the stage's series."""
    register_stage(stage, outcome_type)
    start_http_server(port)

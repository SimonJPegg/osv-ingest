from confluent_kafka import Message

from ingestion.loop import run_until_stopped
from tests.ingestion.fakes import FakeConsumer


def stop_after(calls: int) -> object:
    """A should_stop that says yes on its Nth check."""
    checks = iter(range(calls, -1, -1))
    return lambda: next(checks) == 0


def log_of(count: int) -> list[Message]:
    """A partition with `count` messages."""
    return [Message(topic="t", partition=0, offset=i, value=b"v") for i in range(count)]


def test_batches_go_to_the_handler_until_stopped() -> None:
    """Each consume call's messages reach the handler as one batch."""
    batches: list[list[int | None]] = []
    consumer = FakeConsumer(log_of(5))

    run_until_stopped(
        consumer,
        lambda batch: batches.append([m.offset() for m in batch]),
        stop_after(3),  # type: ignore[arg-type]
        batch_size=2,
    )

    assert batches == [[0, 1], [2, 3], [4]]


def test_empty_polls_are_not_handed_on() -> None:
    """An idle topic must not trigger empty flushes and commits."""
    calls: list[object] = []
    consumer = FakeConsumer([])

    run_until_stopped(consumer, calls.append, stop_after(4))  # type: ignore[arg-type]

    assert (calls, consumer.consume_calls) == ([], 4)


def test_a_stop_requested_before_starting_consumes_nothing() -> None:
    """A SIGTERM during startup exits without touching the topic."""
    consumer = FakeConsumer(log_of(1))

    run_until_stopped(consumer, lambda _: None, lambda: True)

    assert consumer.consume_calls == 0

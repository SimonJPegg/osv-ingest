from collections.abc import Callable

from confluent_kafka import Message

from ingestion.kafka import ConsumerLike


def run_until_stopped(
    consumer: ConsumerLike,
    handle_batch: Callable[[list[Message]], object],
    should_stop: Callable[[], bool],
    *,
    batch_size: int = 500,
    poll_timeout: float = 1.0,
) -> None:
    """Feed consumed batches to a handler until asked to stop; any stage reuses it."""
    while not should_stop():
        # Returns early with fewer (or no) messages if poll_timeout passes first,
        # so a stop request is noticed within about a second when idle.
        messages = consumer.consume(num_messages=batch_size, timeout=poll_timeout)
        if messages:
            handle_batch(messages)

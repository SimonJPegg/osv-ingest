from typing import Any, Literal

from confluent_kafka import Message, TopicPartition
from pydantic import BaseModel, ConfigDict

from messaging.kafka import DeliveryCallback


class PartitionRef(BaseModel):
    """One partition of one topic; frozen, so it can key the fake's offset dicts."""

    model_config = ConfigDict(frozen=True)

    topic: str
    partition: int


class Produced(BaseModel):
    """One message handed to the fake producer, as a test sees it."""

    model_config = ConfigDict(frozen=True)

    topic: str
    key: str | None
    value: bytes | None


class PendingDelivery(BaseModel):
    """A produced message whose delivery report hasn't fired yet."""

    model_config = ConfigDict(frozen=True)

    key: str | None
    on_delivery: DeliveryCallback | None


class FakeProducer:
    """Stands in for confluent's Producer: queues on produce, reports on flush."""

    def __init__(
        self,
        *,
        fail_keys: frozenset[str] = frozenset(),
        undelivered: int = 0,
        full_once: bool = False,
    ) -> None:
        self.sent: list[Produced] = []
        self.pending: list[PendingDelivery] = []
        self.fail_keys = fail_keys
        self.undelivered = undelivered
        self.full_once = full_once
        self.flushed = False

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: str | None = None,
        *,
        on_delivery: DeliveryCallback | None = None,
    ) -> None:
        if self.full_once:
            self.full_once = False
            raise BufferError
        self.sent.append(Produced(topic=topic, key=key, value=value))
        self.pending.append(PendingDelivery(key=key, on_delivery=on_delivery))

    def poll(self, timeout: float = -1) -> int:
        return 0

    def flush(self, timeout: float = -1) -> int:
        self.flushed = True
        # Like librdkafka, each delivery report fires once, then leaves the queue.
        pending, self.pending = self.pending, []
        for delivery in pending:
            error: Any = "broker said no" if delivery.key in self.fail_keys else None
            if delivery.on_delivery is not None:
                delivery.on_delivery(error, None)  # type: ignore[arg-type]
        return self.undelivered

    def sent_to(self, topic: str) -> list[Produced]:
        """What was produced to one topic, in order."""
        return [message for message in self.sent if message.topic == topic]


class FakeConsumer:
    """Serves a fixed log from the committed offsets, like a consumer after restart."""

    def __init__(
        self, log: list[Message], committed: dict[PartitionRef, int] | None = None
    ) -> None:
        self.log = log
        # Shared between "restarts": pass one consumer's .committed to the next.
        self.committed = {} if committed is None else committed
        # Stored offsets: one past each message handed out. A real crash loses them.
        self.position = dict(self.committed)
        self.commit_calls = 0
        self.consume_calls = 0

    def consume(self, num_messages: int = 1, timeout: float = -1) -> list[Message]:
        self.consume_calls += 1
        batch = [m for m in self.log if self._unread(m)][:num_messages]
        for message in batch:
            self.position[partition_of(message)] = (message.offset() or 0) + 1
        return batch

    def commit(self, *, asynchronous: Literal[False]) -> list[TopicPartition]:
        # Like librdkafka with enable.auto.offset.store: commit what consume() gave.
        self.commit_calls += 1
        self.committed.update(self.position)
        return [
            TopicPartition(r.topic, r.partition, o) for r, o in self.position.items()
        ]

    def _unread(self, message: Message) -> bool:
        return (message.offset() or 0) >= self.position.get(partition_of(message), 0)


def partition(topic: str, number: int) -> PartitionRef:
    """Shorthand for tests asserting on committed offsets."""
    return PartitionRef(topic=topic, partition=number)


def partition_of(message: Message) -> PartitionRef:
    """The partition a fake message belongs to; fakes always set both fields."""
    return partition(message.topic() or "", message.partition() or 0)

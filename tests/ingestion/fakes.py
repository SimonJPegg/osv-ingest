from typing import Any

from ingestion.kafka import DeliveryCallback


class FakeProducer:
    """Stands in for confluent's Producer: queues on produce, reports on flush."""

    def __init__(
        self,
        *,
        fail_keys: frozenset[str] = frozenset(),
        undelivered: int = 0,
        full_once: bool = False,
    ) -> None:
        self.sent: list[tuple[str, str | None, bytes | None]] = []
        self.pending: list[tuple[str | None, DeliveryCallback | None]] = []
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
        self.sent.append((topic, key, value))
        self.pending.append((key, on_delivery))

    def poll(self, timeout: float = -1) -> int:
        return 0

    def flush(self, timeout: float = -1) -> int:
        self.flushed = True
        for key, callback in self.pending:
            error: Any = "broker said no" if key in self.fail_keys else None
            if callback is not None:
                callback(error, None)  # type: ignore[arg-type]
        return self.undelivered

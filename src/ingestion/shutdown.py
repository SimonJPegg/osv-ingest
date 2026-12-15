import signal
import threading
from collections.abc import Callable

from loguru import logger


def stop_on_signals() -> Callable[[], bool]:
    """Turn SIGTERM/SIGINT into a flag the consume loop checks between batches."""
    stop = threading.Event()

    def request_stop(signum: int, _frame: object) -> None:
        # Finish the batch in hand, then exit: nothing half-committed.
        logger.info("signal {} received; stopping after this batch", signum)
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    return stop.is_set

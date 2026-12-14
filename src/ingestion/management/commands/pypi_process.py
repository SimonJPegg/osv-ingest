import signal
import threading
from typing import Any

from django.core.management.base import BaseCommand
from loguru import logger

from ingestion.jobs import run_processor_job
from osv_pipeline.ecosystems.pypi import pypi_spec


class Command(BaseCommand):
    """PyPI's processor: osv.raw.pypi to osv.processed, running until stopped."""

    help = "Process PyPI raw records into osv.processed until SIGTERM/SIGINT."

    def handle(self, *args: Any, **options: Any) -> None:
        stop = threading.Event()

        def request_stop(signum: int, _frame: object) -> None:
            # Finish the batch in hand, then exit: nothing half-committed.
            logger.info("signal {} received; stopping after this batch", signum)
            stop.set()

        signal.signal(signal.SIGTERM, request_stop)
        signal.signal(signal.SIGINT, request_stop)
        run_processor_job(pypi_spec(), stop.is_set)
        logger.info("PyPI processor stopped")

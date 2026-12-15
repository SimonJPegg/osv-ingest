from typing import Any

from django.core.management.base import BaseCommand
from loguru import logger

from ingestion.jobs import run_processor_job
from ingestion.shutdown import stop_on_signals
from osv_pipeline.ecosystems.pypi import pypi_spec


class Command(BaseCommand):
    """PyPI's processor: osv.raw.pypi to osv.processed, running until stopped."""

    help = "Process PyPI raw records into osv.processed until SIGTERM/SIGINT."

    def handle(self, *args: Any, **options: Any) -> None:
        run_processor_job(pypi_spec(), stop_on_signals())
        logger.info("PyPI processor stopped")

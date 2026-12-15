from typing import Any

from django.core.management.base import BaseCommand
from loguru import logger

from ingestion.jobs import run_sink_job
from ingestion.shutdown import stop_on_signals


class Command(BaseCommand):
    """The Postgres sink: osv.processed into the advisories tables, until stopped."""

    help = "Store osv.processed in Postgres until SIGTERM/SIGINT."

    def handle(self, *args: Any, **options: Any) -> None:
        run_sink_job(stop_on_signals())
        logger.info("Postgres sink stopped")

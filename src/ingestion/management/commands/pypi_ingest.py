from argparse import ArgumentParser
from pathlib import Path
from typing import Any

from django.core.management.base import BaseCommand

from ingestion.jobs import run_zip_ingest


class Command(BaseCommand):
    """PyPI's ingest job: OSV records onto osv.raw.pypi, exactly as published."""

    help = "Publish PyPI OSV records to osv.raw.pypi."

    def add_arguments(self, parser: ArgumentParser) -> None:
        # Required until Task 7 adds downloading; then omitting it means "fetch".
        parser.add_argument("--zip", type=Path, required=True, dest="zip_path")

    def handle(self, *args: Any, **options: Any) -> None:
        run = run_zip_ingest("PyPI", options["zip_path"])
        self.stdout.write(f"run {run.pk}: published {run.published} of {run.fetched}")

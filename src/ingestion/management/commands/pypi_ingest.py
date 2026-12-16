from argparse import ArgumentParser
from pathlib import Path
from typing import Any

from django.core.management.base import BaseCommand

from ingestion.jobs import run_download_ingest, run_sync, run_zip_ingest


class Command(BaseCommand):
    """PyPI's ingest job: OSV records onto osv.raw.pypi, exactly as published."""

    help = (
        "Publish PyPI OSV records to osv.raw.pypi. With no option, download OSV's "
        "export (a bootstrap). --zip uses a local export. --sync fetches only what "
        "changed since the last successful run."
    )

    def add_arguments(self, parser: ArgumentParser) -> None:
        mode = parser.add_mutually_exclusive_group()
        mode.add_argument("--zip", type=Path, dest="zip_path")
        mode.add_argument("--sync", action="store_true")

    def handle(self, *args: Any, **options: Any) -> None:
        if options["sync"]:
            run = run_sync("PyPI")
        elif options["zip_path"]:
            run = run_zip_ingest("PyPI", options["zip_path"])
        else:
            run = run_download_ingest("PyPI")
        self.stdout.write(f"run {run.pk}: published {run.published} of {run.fetched}")
        if run.error:
            self.stdout.write(self.style.WARNING(run.error))

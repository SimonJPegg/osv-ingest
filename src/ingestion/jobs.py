from pathlib import Path

from django.core.management.base import CommandError

from ingestion.avro import avro_serialiser, load_schema, registry_client
from ingestion.exceptions import BaselineExistsError
from ingestion.kafka import make_producer, raw_topic
from ingestion.models import IngestRun
from ingestion.runs import ingest_zip


def run_zip_ingest(ecosystem: str, zip_path: Path) -> IngestRun:
    """Wire real Kafka and registry clients into a zip bootstrap for one ecosystem."""
    serialise = avro_serialiser(
        registry_client(), load_schema("raw_record/v1"), raw_topic(ecosystem)
    )
    try:
        return ingest_zip(
            zip_path,
            ecosystem=ecosystem,
            producer=make_producer(),
            serialise=serialise,
        )
    except BaselineExistsError as exc:
        # CommandError makes manage.py print the message and exit 1, no traceback.
        raise CommandError(str(exc)) from exc

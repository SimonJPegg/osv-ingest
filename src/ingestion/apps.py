from django.apps import AppConfig


class IngestionConfig(AppConfig):
    """Moves OSV data: fetch jobs, Kafka loops and their run records."""

    name = "ingestion"

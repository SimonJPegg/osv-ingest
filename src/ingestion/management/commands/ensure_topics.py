from typing import Any

from confluent_kafka.admin import AdminClient
from django.conf import settings
from django.core.management.base import BaseCommand

from ingestion.avro import registry_client
from ingestion.kafka import topic_specs
from ingestion.provisioning import configure_subjects, create_topics


class Command(BaseCommand):
    """Provision topics and schemas, so producers never create or register them."""

    help = "Create missing Kafka topics and register their Avro schemas."

    def handle(self, *args: Any, **options: Any) -> None:
        specs = topic_specs()
        create_topics(
            AdminClient({"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS}), specs
        )
        configure_subjects(registry_client(), specs)

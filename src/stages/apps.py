from django.apps import AppConfig


class StagesConfig(AppConfig):
    """Hosts the processor and sink management commands; it has no models."""

    name = "stages"

from django.db import models
from django.utils import timezone


class IngestRun(models.Model):
    """Audit trail for each fetch run; its cursor drives the next incremental sync."""

    class Mode(models.TextChoices):
        BULK = "bulk"
        SYNC = "sync"

    class Status(models.TextChoices):
        RUNNING = "running"
        SUCCEEDED = "succeeded"
        FAILED = "failed"

    ecosystem = models.CharField(max_length=64)
    mode = models.CharField(max_length=16, choices=Mode.choices)
    status = models.CharField(
        max_length=16, choices=Status.choices, default=Status.RUNNING
    )
    source = models.CharField(max_length=512)
    started_at = models.DateTimeField(default=timezone.now)
    finished_at = models.DateTimeField(null=True, blank=True)
    fetched = models.PositiveIntegerField(default=0)
    published = models.PositiveIntegerField(default=0)
    # Newest `modified` seen; set only on success so a failed run never moves it.
    cursor_after = models.DateTimeField(null=True, blank=True)
    error = models.TextField(blank=True)

    class Meta:
        indexes = [models.Index(fields=["ecosystem", "status", "started_at"])]

    def __str__(self) -> str:
        return f"{self.ecosystem} {self.mode} #{self.pk} ({self.status})"

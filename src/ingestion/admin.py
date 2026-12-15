from django.contrib import admin

from config.admin_mixins import ReadOnlyAdminMixin
from ingestion.models import IngestRun


@admin.register(IngestRun)
class IngestRunAdmin(ReadOnlyAdminMixin, admin.ModelAdmin):
    """Audit trail of fetch runs; read-only because the cursor drives the next sync."""

    list_display = (
        "id",
        "ecosystem",
        "mode",
        "status",
        "started_at",
        "finished_at",
        "fetched",
        "published",
        "cursor_after",
    )
    list_filter = ("ecosystem", "mode", "status")
    ordering = ("-started_at",)

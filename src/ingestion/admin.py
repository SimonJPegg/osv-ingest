from django.contrib import admin

from config.admin_mixins import ReadOnlyAdminMixin
from ingestion.models import IngestionIssue, IngestRun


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


@admin.register(IngestionIssue)
class IngestionIssueAdmin(ReadOnlyAdminMixin, admin.ModelAdmin):
    """Issues and dead letters from ClickHouse, for filtering and counting."""

    list_display = ("occurred_at", "outcome", "stage", "reason", "osv_id", "ecosystem")
    list_filter = ("outcome", "stage", "reason", "ecosystem")
    search_fields = ("^osv_id",)
    ordering = ("-occurred_at",)
    # A composite key has no single value to put in a change-page URL.
    list_display_links = None

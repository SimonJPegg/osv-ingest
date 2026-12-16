from django.contrib import admin

from advisories.models import Advisory, AdvisorySource
from config.admin_mixins import ReadOnlyAdminMixin


class AdvisorySourceInline(ReadOnlyAdminMixin, admin.TabularInline):
    """Show which ecosystems hold a view of an advisory, on the advisory's page."""

    model = AdvisorySource
    fields = ("ecosystem", "modified", "processor_version", "updated_at")
    # Django only lets non-editable fields (auto_now) appear if they are read-only.
    readonly_fields = fields
    extra = 0


@admin.register(Advisory)
class AdvisoryAdmin(ReadOnlyAdminMixin, admin.ModelAdmin):
    """Browse stored advisories; the sink rebuilds them from Kafka, so no edits."""

    # updated_at is when we last wrote the row, so a record changing under us shows up.
    list_display = (
        "osv_id",
        "modified",
        "updated_at",
        "published",
        "withdrawn",
        "schema_version",
    )
    list_filter = ("schema_version", ("withdrawn", admin.EmptyFieldListFilter))
    # "^" searches by prefix (LIKE 'GHSA-2m%'), which the osv_id index can serve.
    search_fields = ("^osv_id",)
    ordering = ("-modified",)
    inlines = (AdvisorySourceInline,)


@admin.register(AdvisorySource)
class AdvisorySourceAdmin(ReadOnlyAdminMixin, admin.ModelAdmin):
    """Browse each ecosystem's slice, to see what a processor version wrote."""

    list_display = ("advisory", "ecosystem", "modified", "processor_version")
    list_filter = ("ecosystem", "processor_version")
    # The list prints each advisory's OSV ID; one JOIN beats a query per row.
    list_select_related = ("advisory",)
    search_fields = ("^advisory__osv_id",)
    ordering = ("-modified",)

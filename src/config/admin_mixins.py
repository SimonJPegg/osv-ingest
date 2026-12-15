from django.db.models import Model
from django.http import HttpRequest


class ReadOnlyAdminMixin:
    """Admin for data the pipeline owns: browse it, never edit it by hand."""

    def has_add_permission(
        self, request: HttpRequest, obj: Model | None = None
    ) -> bool:
        """Rows come from the pipeline, not from a form."""
        return False

    def has_change_permission(
        self, request: HttpRequest, obj: Model | None = None
    ) -> bool:
        """With no change permission Django shows the detail page view-only."""
        return False

    def has_delete_permission(
        self, request: HttpRequest, obj: Model | None = None
    ) -> bool:
        """Advisories are rebuilt from Kafka; runs are an audit trail."""
        return False

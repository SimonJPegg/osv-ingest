from django.contrib import admin, messages
from django.db import models, transaction
from django.db.models import Model
from django.http import HttpRequest
from django.urls import URLPattern, path

from policies.clients import opa_session
from policies.exceptions import OpaUnavailableError, RegoCompileError
from policies.forms import PolicyForm
from policies.models import Policy
from policies.preview_views import impact_view
from policies.services import reconcile


def sync_with_warning(request: HttpRequest) -> None:
    """Push Postgres's view to OPA, warning the admin if it can't be done."""
    try:
        with opa_session() as client:
            reconcile(client)
    except (OpaUnavailableError, RegoCompileError) as exc:
        messages.warning(
            request,
            f"Saved, but OPA was not updated ({exc}). The next check or "
            "`manage.py sync_policies` will retry.",
        )


@admin.register(Policy)
class PolicyAdmin(admin.ModelAdmin):
    """The one editable admin: policies are authored here, then enforced by OPA."""

    form = PolicyForm
    list_display = ("name", "enabled", "updated_at")
    list_filter = ("enabled",)
    search_fields = ("name", "description")
    readonly_fields = ("updated_at",)

    def get_readonly_fields(
        self, request: HttpRequest, obj: Model | None = None
    ) -> tuple[str, ...]:
        """Lock the name once saved: it is the Rego package and OPA's policy ID."""
        fixed = tuple(self.readonly_fields)
        return (*fixed, "name") if obj else fixed

    def _sync_on_commit(self, request: HttpRequest) -> None:
        """Wait for Postgres to commit, so OPA never holds what the database lost."""
        transaction.on_commit(lambda: sync_with_warning(request))

    def save_model(
        self, request: HttpRequest, obj: Model, form: PolicyForm, change: bool
    ) -> None:
        """Save, then reconcile OPA once the transaction commits."""
        super().save_model(request, obj, form, change)
        self._sync_on_commit(request)

    def delete_model(self, request: HttpRequest, obj: Model) -> None:
        """Delete, then reconcile OPA so the policy stops being enforced."""
        super().delete_model(request, obj)
        self._sync_on_commit(request)

    def delete_queryset(self, request: HttpRequest, queryset: models.QuerySet) -> None:
        """Bulk delete skips delete_model, so reconcile here as well."""
        super().delete_queryset(request, queryset)
        self._sync_on_commit(request)

    def get_urls(self) -> list[URLPattern]:
        """Add the impact preview endpoint, behind the admin's login and CSRF checks."""
        wrap = self.admin_site.admin_view
        extra = [
            path(
                "preview/impact/",
                wrap(impact_view),
                name="policies_policy_preview_impact",
            ),
        ]
        # Ours first: the admin's own "<id>/" patterns would otherwise swallow them.
        return [*extra, *super().get_urls()]

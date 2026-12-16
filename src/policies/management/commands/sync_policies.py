from typing import Any

from django.core.management.base import BaseCommand, CommandError

from policies.clients import opa_session
from policies.exceptions import OpaUnavailableError, RegoCompileError
from policies.services import reconcile


class Command(BaseCommand):
    """Make OPA hold exactly the enabled policies, e.g. after OPA restarts."""

    help = "Push enabled policies to OPA and remove ones that are gone."

    def handle(self, *args: Any, **options: Any) -> None:
        """Run one reconcile and print what changed."""
        try:
            with opa_session() as client:
                report = reconcile(client)
        except (OpaUnavailableError, RegoCompileError) as exc:
            raise CommandError(str(exc)) from exc
        self.stdout.write(
            f"pushed {len(report.pushed)}, deleted {len(report.deleted)}, "
            f"unchanged {report.unchanged}"
        )

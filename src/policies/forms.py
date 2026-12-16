from typing import Any

from django import forms
from django.core.exceptions import ValidationError

from policies.clients import opa_session
from policies.exceptions import OpaUnavailableError, RegoCompileError, RegoError
from policies.models import Policy, validate_no_package_line
from policies.services import validate_body


def describe(error: RegoError) -> str:
    """Show a compile error with its line in the body, when OPA gave one."""
    return f"line {error.row}: {error.message}" if error.row else error.message


class PolicyForm(forms.ModelForm):
    """Admin form that refuses a body OPA can't compile, so nothing broken is stored."""

    class Meta:
        model = Policy
        fields = ("name", "description", "body", "enabled")

    def clean(self) -> dict[str, Any]:
        """Compile the body once the field-level checks have passed."""
        cleaned = super().clean() or {}
        # The admin makes `name` read-only once saved, which drops it from the form's
        # data, so fall back to the instance. Without this an edit skipped validation.
        name = cleaned.get("name") or self.instance.name
        body = cleaned.get("body")
        if name and body and not self.errors:
            self._check_body(name, body)
        return cleaned

    def _check_body(self, name: str, body: str) -> None:
        """Run the cheap local check first, so a package line never reaches OPA."""
        try:
            validate_no_package_line(body)
        except ValidationError as exc:
            # Adding the error here excludes the field from model validation, which
            # would otherwise report the same message a second time.
            self.add_error("body", exc)
        else:
            self._compile(name, body)

    def _compile(self, name: str, body: str) -> None:
        """Turn OPA's answer into form errors on the body field."""
        try:
            with opa_session() as client:
                validate_body(client, name, body)
        except RegoCompileError as exc:
            messages = [describe(e) for e in exc.errors] or [str(exc)]
            raise ValidationError({"body": messages}) from exc
        except OpaUnavailableError as exc:
            raise ValidationError(
                {"body": "Can't validate: OPA is unreachable. Nothing was saved."}
            ) from exc

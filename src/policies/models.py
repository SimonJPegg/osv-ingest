from django.core.validators import RegexValidator
from django.db import models

from policies.exceptions import PackageLineError
from policies.rego import has_package_line


def validate_no_package_line(body: str) -> None:
    """Reject a body that sets its own package, since the system chooses it."""
    if has_package_line(body):
        raise PackageLineError()


class Policy(models.Model):
    """A Rego rule body managed in the admin and enforced by OPA."""

    name = models.CharField(
        max_length=64,
        unique=True,
        validators=[
            RegexValidator(
                r"^[a-z][a-z0-9_]*$",
                "Lower-case letters, digits and underscores, starting with a letter.",
            )
        ],
        help_text="Becomes the Rego package policies.<name>. Fixed once created.",
    )
    description = models.TextField(blank=True)
    body = models.TextField(
        validators=[validate_no_package_line],
        help_text="Rules only, no package line. Define a `deny` set of reasons.",
    )
    enabled = models.BooleanField(default=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["name"]
        verbose_name_plural = "policies"

    def __str__(self) -> str:
        return self.name

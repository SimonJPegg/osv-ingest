"""Pure helpers for turning a stored policy body into the Rego text OPA receives."""

import re

from policies.exceptions import RegoError


def policy_package(name: str) -> str:
    """Return the Rego package a policy lives in, so bodies can't pick their own."""
    return f"policies.{name}"


def scratch_package(name: str) -> str:
    """Return the throwaway package used to compile a draft without installing it."""
    return f"scratch.{name}"


def policy_id(name: str) -> str:
    """Return the OPA policy ID for a policy, under the prefix we own."""
    return f"policies/{name}"


def scratch_id(name: str) -> str:
    """Return the OPA policy ID for a draft being validated."""
    return f"scratch/{name}"


def header(package: str) -> str:
    """Return the one line we prepend, so line numbers shift by a known amount."""
    return f"package {package}\n"


def full_rego(package: str, body: str) -> str:
    """Return the text OPA stores: our header, then the author's body."""
    return header(package) + body


def has_package_line(body: str) -> bool:
    """Spot a `package` statement at the start of a line, which we add ourselves."""
    return re.search(r"^\s*package\s", body, flags=re.MULTILINE) is not None


def _body_row(row: int | None, package: str) -> int | None:
    """Shift an OPA row to the author's body, or None if it points at our header."""
    if row is None:
        return None
    shifted = row - header(package).count("\n")
    return shifted if shifted >= 1 else None


def adjust_errors(errors: tuple[RegoError, ...], package: str) -> tuple[RegoError, ...]:
    """Make compile-error rows match what the author sees in the editor."""
    return tuple(
        RegoError(message=error.message, row=_body_row(error.row, package))
        for error in errors
    )

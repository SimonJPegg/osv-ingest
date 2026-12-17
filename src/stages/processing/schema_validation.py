import json
from collections.abc import Iterable, Mapping

from jsonschema.exceptions import ValidationError
from jsonschema.protocols import Validator
from pydantic import BaseModel, ConfigDict

from stages.processing.exceptions import NoOsvSchemasError, RecordParseError


class SchemaFinding(BaseModel):
    """One data-quality caveat found while checking a record; it never rejects it."""

    model_config = ConfigDict(frozen=True)

    reason: str
    detail: str


def _version_key(version: str) -> tuple[int, ...]:
    """Order '1.9.3' after '1.9.0'; raises ValueError for anything not dotted ints."""
    return tuple(int(part) for part in version.split("."))


def choose_version(declared: str, available: Iterable[str]) -> str:
    """The declared schema if we have it, else the closest older one, else nearest."""
    ordered = sorted(available, key=_version_key)
    if not ordered:
        raise NoOsvSchemasError()
    if declared in ordered:
        return declared
    try:
        wanted = _version_key(declared)
    except ValueError:
        # Not a version at all, so there is no "older"; the newest is the best guess.
        return ordered[-1]
    older = [version for version in ordered if _version_key(version) <= wanted]
    # Declared older than everything we hold (e.g. 1.0.0): use the oldest we have.
    return older[-1] if older else ordered[0]


def _error_path(error: ValidationError) -> str:
    """Where in the record an error is, as a JSON pointer such as /affected/0."""
    return "/" + "/".join(str(part) for part in error.absolute_path)


def _schema_invalid(errors: list[ValidationError]) -> SchemaFinding:
    """Summarise all of a record's errors as one finding: records, not errors."""
    # Sorted so the same record always reports the same first error.
    first, *rest = sorted(errors, key=_error_path)
    # Messages can quote the whole offending value, so cap the length.
    detail = f"{_error_path(first)}: {first.message}"[:300]
    if rest:
        detail += f" (and {len(rest)} more)"
    return SchemaFinding(reason="schema_invalid", detail=detail)


def _declared_version(record: object) -> str:
    """The schema_version a record claims; the OSV spec says 1.0.0 when absent."""
    declared = record.get("schema_version") if isinstance(record, dict) else None
    return declared if isinstance(declared, str) else "1.0.0"


def validate_schema(
    payload: str, validators: Mapping[str, Validator]
) -> tuple[SchemaFinding, ...]:
    """Check a record against its declared OSV schema; findings, never a rejection."""
    try:
        record = json.loads(payload)
    except json.JSONDecodeError as exc:
        raise RecordParseError() from exc
    declared = _declared_version(record)
    version = choose_version(declared, validators)
    findings = []
    if declared not in validators:
        findings.append(
            SchemaFinding(
                reason="unknown_schema_version",
                detail=f"{declared} has no schema; checked against {version}",
            )
        )
    errors = list(validators[version].iter_errors(record))
    if errors:
        findings.append(_schema_invalid(errors))
    return tuple(findings)

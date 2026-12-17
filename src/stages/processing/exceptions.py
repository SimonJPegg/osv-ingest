# Messages live in each class (ruff TRY003). Raise as `raise XError() from exc`
# so the underlying cause (e.g. the Pydantic error) stays on __cause__.

from osv_errors import RecordError, StateError


class RecordParseError(RecordError):
    """A payload isn't a usable OSV record: bad JSON or a missing/invalid field."""

    def __init__(self) -> None:
        super().__init__("payload is not a valid OSV record")


class RecordIdMismatchError(RecordError):
    """The payload's id differs from the message key it was published under."""

    def __init__(self) -> None:
        super().__init__("payload id does not match the message key")


class NoOsvSchemasError(StateError):
    """Schema validation was asked to run with no OSV schemas to validate against."""

    def __init__(self) -> None:
        super().__init__("no OSV schemas were provided")

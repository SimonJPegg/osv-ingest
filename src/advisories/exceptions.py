# Messages live in each class (ruff TRY003). Raise as `raise XError() from exc`.


class InvalidVersionError(Exception):
    """A version the caller asked about isn't a valid PEP 440 version."""

    def __init__(self) -> None:
        super().__init__("version is not a valid PEP 440 version")


class MalformedAffectedError(Exception):
    """A record's `affected` data isn't shaped the way OSV says it must be."""

    def __init__(self) -> None:
        super().__init__("record has a malformed affected entry")


class RecordNotFoundError(Exception):
    """No stored record has the ID that was asked for."""

    def __init__(self) -> None:
        super().__init__("no record has this ID")

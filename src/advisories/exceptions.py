# Messages live in each class (ruff TRY003). Raise as `raise XError() from exc`.


class MalformedAffectedError(Exception):
    """A record's `affected` data isn't shaped the way OSV says it must be."""

    def __init__(self) -> None:
        super().__init__("record has a malformed affected entry")

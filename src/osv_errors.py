"""The categories every error this project raises on purpose falls into.

The category says what a handler should do, so a new error only has to pick one. The
specific errors stay next to the code that raises them, each with its own message.
"""


class OsvError(Exception):
    """Root of every error the project raises deliberately."""


class RecordError(OsvError):
    """One record is unusable. A stage dead-letters it and carries on with the rest."""


class InfrastructureError(OsvError):
    """A dependency failed or didn't answer. Never dead-letter it: retry or restart."""


class RequestError(OsvError):
    """The caller asked for something invalid or absent. Say so and change nothing."""


class StateError(OsvError):
    """The system is in the wrong state or misconfigured, and an operator has to act."""

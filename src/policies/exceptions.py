# Messages live in each class (ruff TRY003). Raise as `raise XError() from exc`.
from pydantic import BaseModel, ConfigDict


class RegoError(BaseModel):
    """One compile error from OPA, with the line it points at when it gave one."""

    model_config = ConfigDict(frozen=True)

    message: str
    row: int | None = None


class OpaUnavailableError(Exception):
    """OPA can't be reached or answered unexpectedly, so no verdict is possible."""

    def __init__(self) -> None:
        super().__init__("OPA is unavailable")


class OpaEvaluationError(Exception):
    """A policy failed while running, which must never be read as 'allowed'."""

    def __init__(self) -> None:
        super().__init__("a policy failed during evaluation")


class RegoCompileError(Exception):
    """OPA refused a policy body; `errors` says where and why."""

    def __init__(self, errors: tuple[RegoError, ...]) -> None:
        super().__init__("policy does not compile")
        self.errors = errors

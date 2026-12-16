# Messages live in each class (ruff TRY003). Raise as `raise XError() from exc`.
from django.core.exceptions import ValidationError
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


class PackageLineError(ValidationError):
    """A body set its own package, which the system chooses from the policy name."""

    def __init__(self) -> None:
        super().__init__(
            "Remove the package line: the package is set from the policy name.",
            code="package_line",
        )


class PolicyBrokenError(RegoCompileError):
    """A stored, enabled policy no longer compiles, so no check can be trusted."""

    def __init__(self, name: str, errors: tuple[RegoError, ...]) -> None:
        super().__init__(errors)
        self.name = name
        self.args = (f"policy {name} does not compile",)


class PolicyFailedError(OpaEvaluationError):
    """A named policy failed while running, so no verdict is possible."""

    def __init__(self, name: str) -> None:
        super().__init__()
        self.name = name
        self.args = (f"policy {name} failed during evaluation",)

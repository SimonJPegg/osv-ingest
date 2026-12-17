# Messages live in each class (ruff TRY003). Raise as `raise XError() from exc`.
from django.core.exceptions import ValidationError
from pydantic import BaseModel, ConfigDict

from osv_errors import InfrastructureError, RequestError, StateError


class RegoError(BaseModel):
    """One compile error from OPA, with the line it points at when it gave one."""

    model_config = ConfigDict(frozen=True)

    message: str
    row: int | None = None


class OpaUnavailableError(InfrastructureError):
    """OPA can't be reached or answered unexpectedly, so no verdict is possible."""

    def __init__(self) -> None:
        super().__init__("OPA is unavailable")


class OpaEvaluationError(StateError):
    """A policy failed while running, which must never be read as 'allowed'."""

    def __init__(self) -> None:
        super().__init__("a policy failed during evaluation")


class RegoCompileError(StateError):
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


class InvalidPreviewRequestError(RequestError):
    """A preview request isn't what the panel sends; `reason` is safe to show."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class PreviewNotJsonError(InvalidPreviewRequestError):
    """The request body isn't JSON."""

    def __init__(self) -> None:
        super().__init__("body is not valid JSON")


class PreviewNotObjectError(InvalidPreviewRequestError):
    """The request body is JSON but not an object."""

    def __init__(self) -> None:
        super().__init__("body must be a JSON object")


class PreviewPolicyMissingError(InvalidPreviewRequestError):
    """There is no policy text to preview."""

    def __init__(self) -> None:
        super().__init__("the policy body must be non-empty text")


class PreviewPolicyTooLongError(InvalidPreviewRequestError):
    """The policy text is bigger than a preview will take."""

    def __init__(self) -> None:
        super().__init__("the policy body is too long to preview")


class ImpactEvaluationError(RequestError):
    """The draft failed on one advisory, so the impact can't be trusted."""

    def __init__(self, vulnerability: str) -> None:
        super().__init__(f"the policy failed while evaluating {vulnerability}")
        self.vulnerability = vulnerability

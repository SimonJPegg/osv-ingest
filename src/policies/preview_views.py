"""The admin-only endpoint behind the impact preview on the policy page."""

import json
from collections.abc import Callable
from functools import wraps
from typing import Any

from django.conf import settings
from django.contrib.auth.models import PermissionsMixin
from django.http import HttpRequest, HttpResponse, JsonResponse
from django.views.decorators.http import require_POST

from advisories.catalog import vulnerability_catalog
from policies.clients import opa_session
from policies.exceptions import (
    ImpactEvaluationError,
    InvalidPreviewRequestError,
    OpaUnavailableError,
    PackageLineError,
    PreviewNotJsonError,
    PreviewNotObjectError,
    PreviewPolicyMissingError,
    PreviewPolicyTooLongError,
    RegoCompileError,
    RegoError,
)
from policies.impact import preview_impact
from policies.models import validate_no_package_line

View = Callable[[HttpRequest], HttpResponse]


def change_required(view: View) -> View:
    """Only people who may edit policies may run a draft over every advisory."""

    @wraps(view)
    def guarded(request: HttpRequest) -> HttpResponse:
        user = request.user
        allowed = isinstance(user, PermissionsMixin) and user.has_perm(
            "policies.change_policy"
        )
        if not allowed:
            return JsonResponse({"error": "not allowed"}, status=403)
        return view(request)

    return guarded


def _payload(request: HttpRequest) -> dict[str, Any]:
    """The request's JSON object, or a specific error the panel can show."""
    try:
        payload = json.loads(request.body)
    except ValueError as exc:
        raise PreviewNotJsonError() from exc
    if not isinstance(payload, dict):
        raise PreviewNotObjectError()
    return payload


def _policy_body(payload: dict[str, Any]) -> str:
    """The draft's Rego, checked for the things the form checks before OPA."""
    body = payload.get("body")
    if not isinstance(body, str) or not body.strip():
        raise PreviewPolicyMissingError()
    if len(body) > 50_000:
        raise PreviewPolicyTooLongError()
    try:
        validate_no_package_line(body)
    except PackageLineError as exc:
        raise InvalidPreviewRequestError(exc.messages[0]) from exc
    return body


def _errors(errors: tuple[RegoError, ...], status: int) -> JsonResponse:
    """The panel's error shape: a list of messages, each with an optional row."""
    return JsonResponse({"errors": [e.model_dump() for e in errors]}, status=status)


def _message(text: str, status: int) -> JsonResponse:
    """One message with no line number."""
    return _errors((RegoError(message=text),), status)


@require_POST
@change_required
def impact_view(request: HttpRequest) -> HttpResponse:
    """List the advisories the draft would block, on the server with strict errors."""
    try:
        body = _policy_body(_payload(request))
        catalog = vulnerability_catalog()
        with opa_session() as client:
            result = preview_impact(
                client,
                body,
                catalog,
                cap=settings.POLICY_IMPACT_ROW_CAP,
                seconds=settings.POLICY_IMPACT_SECONDS,
            )
    except InvalidPreviewRequestError as exc:
        return _message(exc.reason, 400)
    except RegoCompileError as exc:
        return _errors(exc.errors, 400)
    except ImpactEvaluationError as exc:
        return _message(str(exc), 422)
    except OpaUnavailableError:
        return _message("OPA is unreachable", 503)
    return JsonResponse(result.model_dump(mode="json"))

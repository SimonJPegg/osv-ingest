from collections.abc import Mapping
from typing import Any
from urllib.parse import quote

import httpx
from pydantic import BaseModel, ConfigDict

from policies.exceptions import (
    OpaEvaluationError,
    OpaUnavailableError,
    RegoCompileError,
    RegoError,
)
from policies.metrics import OPA_REQUEST_SECONDS


def build_opa_client(url: str, timeout_seconds: float) -> httpx.Client:
    """Make the HTTP client with an explicit timeout, so a hung OPA can't hang us."""
    return httpx.Client(base_url=url, timeout=timeout_seconds)


def _rego_errors(response: httpx.Response) -> tuple[RegoError, ...]:
    """Read OPA's compile errors, tolerating a body that isn't the usual shape."""
    try:
        errors = response.json().get("errors", [])
    except ValueError:
        return ()
    return tuple(
        RegoError(
            message=error.get("message", "unknown error"),
            row=error.get("location", {}).get("row"),
        )
        for error in errors
    )


def _require_success(response: httpx.Response) -> None:
    """Treat any non-2xx answer as OPA being unusable."""
    try:
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise OpaUnavailableError() from exc


class OpaClient(BaseModel):
    """The few OPA REST calls we use, so nothing else knows its URLs or errors."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    http: httpx.Client

    def _send(
        self, operation: str, method: str, url: str, **kwargs: Any
    ) -> httpx.Response:
        """Send one timed request; connection failures and timeouts become one error."""
        try:
            with OPA_REQUEST_SECONDS.labels(operation).time():
                return self.http.request(method, url, **kwargs)
        except httpx.TransportError as exc:
            raise OpaUnavailableError() from exc

    def put_policy(self, policy_id: str, rego: str) -> None:
        """Install or replace a policy; a body OPA can't compile raises."""
        response = self._send(
            "put_policy",
            "PUT",
            f"/v1/policies/{quote(policy_id, safe='/')}",
            content=rego.encode(),
            headers={"Content-Type": "text/plain"},
        )
        if response.status_code == httpx.codes.BAD_REQUEST:
            raise RegoCompileError(_rego_errors(response))
        _require_success(response)

    def delete_policy(self, policy_id: str) -> None:
        """Remove a policy; one that is already gone counts as removed."""
        response = self._send(
            "delete_policy", "DELETE", f"/v1/policies/{quote(policy_id, safe='/')}"
        )
        if response.status_code != httpx.codes.NOT_FOUND:
            _require_success(response)

    def list_policies(self) -> Mapping[str, str]:
        """Return every installed policy's text by ID, for reconciling."""
        response = self._send("list_policies", "GET", "/v1/policies")
        _require_success(response)
        return {item["id"]: item["raw"] for item in response.json().get("result", [])}

    def deny(
        self,
        name: str,
        policy_input: Mapping[str, object],
        namespace: str = "policies",
    ) -> tuple[Any, ...]:
        """Run one policy's `deny` set; empty or undefined means no denials."""
        response = self._send(
            "deny",
            "POST",
            f"/v1/data/{quote(namespace, safe='')}/{quote(name, safe='')}/deny",
            # Without this OPA turns a runtime error in a rule into "undefined",
            # which reads as "no denials": a broken policy would allow everything.
            params={"strict-builtin-errors": "true"},
            json={"input": policy_input},
        )
        if response.status_code == httpx.codes.INTERNAL_SERVER_ERROR:
            raise OpaEvaluationError()
        _require_success(response)
        return tuple(response.json().get("result", ()))

"""An in-memory stand-in for OPA's policy API, so policy tests need no server."""

from collections.abc import Callable, Generator
from contextlib import AbstractContextManager, contextmanager
from typing import Any

import httpx

from policies.opa import OpaClient


def broken_row(text: str) -> int:
    """Return the 1-based line holding BROKEN, the marker for 'does not compile'."""
    return next(i for i, line in enumerate(text.splitlines(), 1) if "BROKEN" in line)


def fake_opa(
    store: dict[str, str],
    denials: dict[str, list[Any] | None] | None = None,
) -> Callable[[httpx.Request], httpx.Response]:
    """Serve the policy API from a dict; BROKEN fails to compile.

    `denials` maps a policy name to the `deny` set it returns, or None for an
    evaluation error (OPA's 500).
    """

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.startswith("/v1/data/"):
            return deny(request.url.path.split("/")[-2])
        policy_id = request.url.path.removeprefix("/v1/policies").lstrip("/")
        match request.method:
            case "PUT":
                return put(policy_id, request.content.decode())
            case "DELETE":
                store.pop(policy_id, None)
                return httpx.Response(200, json={})
            case _:
                result = [{"id": pid, "raw": raw} for pid, raw in store.items()]
                return httpx.Response(200, json={"result": result})

    def deny(name: str) -> httpx.Response:
        table = denials or {}
        # "*" answers for any policy name, e.g. a preview's random scratch name.
        result = table.get(name, table.get("*", []))
        if result is None:
            return httpx.Response(500, json={"code": "internal_error"})
        return httpx.Response(200, json={"result": result})

    def put(policy_id: str, text: str) -> httpx.Response:
        if "BROKEN" in text:
            error = {
                "message": "rego_parse_error",
                "location": {"row": broken_row(text)},
            }
            return httpx.Response(400, json={"errors": [error]})
        store[policy_id] = text
        return httpx.Response(200, json={})

    return handler


def client_for(handler: Callable[[httpx.Request], httpx.Response]) -> OpaClient:
    """An OpaClient whose HTTP layer is the given function."""
    http = httpx.Client(
        base_url="http://opa:8181", transport=httpx.MockTransport(handler)
    )
    return OpaClient(http=http)


def session_for(
    handler: Callable[[httpx.Request], httpx.Response],
) -> Callable[[], AbstractContextManager[OpaClient]]:
    """A drop-in for `opa_session` that talks to the given fake."""

    @contextmanager
    def session() -> Generator[OpaClient]:
        yield client_for(handler)

    return session


def unreachable(request: httpx.Request) -> httpx.Response:
    """Fail the way a stopped OPA does."""
    raise httpx.ConnectError("refused", request=request)

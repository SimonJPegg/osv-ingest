import json
from collections.abc import Callable

import httpx
import pytest
from prometheus_client import REGISTRY

from policies.exceptions import (
    OpaEvaluationError,
    OpaUnavailableError,
    RegoCompileError,
    RegoError,
)
from policies.opa import OpaClient


def client_for(handler: Callable[[httpx.Request], httpx.Response]) -> OpaClient:
    """An OpaClient whose HTTP layer is a function, so no OPA is needed."""
    http = httpx.Client(
        base_url="http://opa:8181", transport=httpx.MockTransport(handler)
    )
    return OpaClient(http=http)


def refuse_connection(request: httpx.Request) -> httpx.Response:
    """Fail the way an unreachable host does."""
    raise httpx.ConnectError("refused", request=request)


def time_out(request: httpx.Request) -> httpx.Response:
    """Fail the way a hung server does."""
    raise httpx.ReadTimeout("slow", request=request)


def test_put_policy_sends_the_body_as_text() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={})

    client_for(handler).put_policy("policies/block_malware", "package x\n")

    assert seen[0].method == "PUT"
    assert seen[0].url.path == "/v1/policies/policies/block_malware"
    assert seen[0].content == b"package x\n"
    assert seen[0].headers["content-type"] == "text/plain"


def test_put_policy_raises_compile_errors_with_rows() -> None:
    body = {
        "errors": [
            {"message": "var nope is unsafe", "location": {"row": 3, "col": 3}},
            {"message": "no location"},
        ]
    }

    with pytest.raises(RegoCompileError) as caught:
        client_for(lambda _: httpx.Response(400, json=body)).put_policy("p", "x")

    assert caught.value.errors == (
        RegoError(message="var nope is unsafe", row=3),
        RegoError(message="no location", row=None),
    )


def test_put_policy_tolerates_a_400_that_is_not_json() -> None:
    with pytest.raises(RegoCompileError) as caught:
        client_for(lambda _: httpx.Response(400, text="nope")).put_policy("p", "x")

    assert caught.value.errors == ()


@pytest.mark.parametrize(
    "handler",
    [refuse_connection, time_out, lambda _: httpx.Response(503)],
    ids=["refused", "timeout", "503"],
)
def test_every_call_reports_an_unusable_opa(
    handler: Callable[[httpx.Request], httpx.Response],
) -> None:
    client = client_for(handler)
    calls = (
        lambda: client.put_policy("p", "x"),
        lambda: client.delete_policy("p"),
        lambda: client.list_policies(),
        lambda: client.deny("p", {}),
    )

    for call in calls:
        with pytest.raises(OpaUnavailableError):
            call()


@pytest.mark.parametrize("status", [500, 502], ids=["500", "502"])
def test_a_server_error_outside_evaluation_is_unavailable(status: int) -> None:
    client = client_for(lambda _: httpx.Response(status))

    with pytest.raises(OpaUnavailableError):
        client.put_policy("p", "x")
    with pytest.raises(OpaUnavailableError):
        client.list_policies()


def test_delete_policy_treats_missing_as_removed() -> None:
    client_for(lambda _: httpx.Response(404)).delete_policy("policies/gone")


def test_delete_policy_sends_a_delete() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={})

    client_for(handler).delete_policy("policies/old")

    assert (seen[0].method, seen[0].url.path) == ("DELETE", "/v1/policies/policies/old")


def test_list_policies_maps_ids_to_text() -> None:
    body = {
        "result": [{"id": "policies/a", "raw": "A", "ast": {}}, {"id": "b", "raw": "B"}]
    }

    listed = client_for(lambda _: httpx.Response(200, json=body)).list_policies()

    assert dict(listed) == {"policies/a": "A", "b": "B"}


def test_list_policies_with_nothing_installed_is_empty() -> None:
    assert (
        dict(client_for(lambda _: httpx.Response(200, json={})).list_policies()) == {}
    )


def test_deny_posts_the_input_and_asks_for_strict_errors() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"result": [{"message": "bad"}]})

    reasons = client_for(handler).deny("block_malware", {"package": None})

    assert reasons == ({"message": "bad"},)
    assert seen[0].url.path == "/v1/data/policies/block_malware/deny"
    assert seen[0].url.params["strict-builtin-errors"] == "true"
    assert json.loads(seen[0].content) == {"input": {"package": None}}


@pytest.mark.parametrize("body", [{}, {"result": []}], ids=["undefined", "empty set"])
def test_deny_with_no_result_means_no_denials(body: dict[str, list[str]]) -> None:
    assert client_for(lambda _: httpx.Response(200, json=body)).deny("p", {}) == ()


def test_deny_500_is_an_evaluation_error_not_an_allow() -> None:
    with pytest.raises(OpaEvaluationError):
        client_for(lambda _: httpx.Response(500, json={})).deny("p", {})


def test_deny_unreachable_is_unavailable() -> None:
    with pytest.raises(OpaUnavailableError):
        client_for(refuse_connection).deny("p", {})


def test_policy_names_cannot_escape_the_path() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={})

    client_for(handler).deny("../../system", {})

    assert seen[0].url.raw_path.startswith(b"/v1/data/policies/..%2F..%2Fsystem/deny")


def test_deny_can_query_another_namespace() -> None:
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(200, json={"result": []})

    client_for(handler).deny("draft", {}, namespace="scratch")
    client_for(handler).deny("block_x", {})

    assert paths == ["/v1/data/scratch/draft/deny", "/v1/data/policies/block_x/deny"]


def opa_calls(operation: str) -> float:
    """How many timed OPA calls of one kind have been recorded so far."""
    value = REGISTRY.get_sample_value(
        "osv_opa_request_seconds_count", {"operation": operation}
    )
    return value or 0.0


@pytest.mark.parametrize(
    ("operation", "call"),
    [
        ("list_policies", lambda c: c.list_policies()),
        ("delete_policy", lambda c: c.delete_policy("policies/a")),
        ("put_policy", lambda c: c.put_policy("policies/a", "package x")),
        ("deny", lambda c: c.deny("a", {})),
    ],
)
def test_each_opa_call_is_timed_under_its_operation(
    operation: str, call: Callable[[OpaClient], object]
) -> None:
    before = opa_calls(operation)

    call(client_for(lambda request: httpx.Response(200, json={})))

    assert opa_calls(operation) == before + 1


def test_a_failed_opa_call_is_still_timed() -> None:
    before = opa_calls("list_policies")

    with pytest.raises(OpaUnavailableError):
        client_for(refuse_connection).list_policies()

    assert opa_calls("list_policies") == before + 1

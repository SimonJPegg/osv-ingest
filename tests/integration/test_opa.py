"""The OPA client against a real OPA, in a throwaway container of the pinned image."""

import re
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest

from policies.exceptions import OpaEvaluationError, RegoCompileError
from policies.opa import OpaClient, build_opa_client

pytestmark = pytest.mark.integration


def pinned_image() -> str:
    """Read the tag from docker-compose.yml, so the test can't drift from the stack."""
    compose = Path("docker-compose.yml").read_text()
    match = re.search(r"image: (openpolicyagent/opa:\S+)", compose)
    assert match
    return match.group(1)


def docker(*args: str) -> str:
    """Run docker and return stdout; a failure fails the test."""
    done = subprocess.run(  # noqa: S603
        ["docker", *args],  # noqa: S607
        check=True,
        capture_output=True,
        text=True,
    )
    return done.stdout.strip()


def wait_until_healthy(url: str) -> None:
    """Poll /health, because the container is 'started' before OPA is listening."""
    for _ in range(50):
        try:
            if httpx.get(f"{url}/health", timeout=1).is_success:
                return
        except httpx.TransportError:
            time.sleep(0.2)
    pytest.fail("OPA did not become healthy")


@pytest.fixture(scope="module")
def opa() -> Iterator[OpaClient]:
    """A fresh OPA on a random localhost port, removed afterwards."""
    container = docker(
        "run",
        "-d",
        "--rm",
        "-p",
        "127.0.0.1::8181",
        pinned_image(),
        "run",
        "--server",
        "--addr=0.0.0.0:8181",
    )
    try:
        port = docker("port", container, "8181/tcp").splitlines()[0].rsplit(":", 1)[1]
        url = f"http://127.0.0.1:{port}"
        wait_until_healthy(url)
        yield OpaClient(http=build_opa_client(url, timeout_seconds=5))
    finally:
        docker("rm", "-f", container)


def test_a_policy_round_trips(opa: OpaClient) -> None:
    rego = (
        "package policies.it_works\n"
        "deny contains reason if {\n"
        '    input.package.name == "evil"\n'
        '    reason := {"message": "nope"}\n'
        "}\n"
    )

    opa.put_policy("policies/it_works", rego)

    assert opa.list_policies()["policies/it_works"] == rego
    assert opa.deny("it_works", {"package": {"name": "evil"}}) == ({"message": "nope"},)
    assert opa.deny("it_works", {"package": {"name": "fine"}}) == ()

    opa.delete_policy("policies/it_works")
    assert "policies/it_works" not in opa.list_policies()


def test_a_compile_error_reports_the_row(opa: OpaClient) -> None:
    rego = "package policies.broken\ndeny contains x if {\n    x := nope\n}\n"

    with pytest.raises(RegoCompileError) as caught:
        opa.put_policy("policies/broken", rego)

    assert [error.row for error in caught.value.errors] == [3]


def test_a_runtime_error_fails_the_check_instead_of_allowing(opa: OpaClient) -> None:
    rego = "package policies.divides\ndeny contains x if { x := 1 / input.zero }\n"
    opa.put_policy("policies/divides", rego)

    with pytest.raises(OpaEvaluationError):
        opa.deny("divides", {"zero": 0})

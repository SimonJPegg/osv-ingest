"""The OPA client against a real OPA, in a throwaway container of the pinned image."""

import re
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest

from advisories.catalog import vulnerability_catalog
from advisories.models import Advisory
from policies.evaluation import check_package, prepare
from policies.exceptions import (
    ImpactEvaluationError,
    OpaEvaluationError,
    PolicyFailedError,
    RegoCompileError,
)
from policies.impact import preview_impact
from policies.inputs import PackageSubject
from policies.models import Policy
from policies.opa import OpaClient, build_opa_client
from policies.services import reconcile, validate_body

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


@pytest.mark.django_db
def test_seeded_policies_reconcile_cleanly_and_idempotently(opa: OpaClient) -> None:
    first = reconcile(opa)
    second = reconcile(opa)

    assert set(first.pushed) == {"policies/block_malware", "policies/block_severe"}
    # The text OPA hands back must equal what we sent, or every check would re-push.
    assert (second.pushed, second.deleted) == ((), ())


@pytest.mark.django_db
def test_seeded_policies_block_what_they_should(opa: OpaClient) -> None:
    reconcile(opa)
    mal = {
        "vulnerabilities": [
            {"id": "MAL-1", "primary": {"id": "MAL-1", "source": "MAL"}}
        ]
    }
    high = {
        "vulnerabilities": [
            {
                "id": "CVE-1",
                "primary": {
                    "id": "GHSA-1",
                    "source": "GHSA",
                    "severity": {"label": "HIGH"},
                },
            }
        ]
    }
    low = {
        "vulnerabilities": [
            {
                "id": "CVE-2",
                "primary": {
                    "id": "GHSA-2",
                    "source": "GHSA",
                    "severity": {"label": "LOW"},
                },
            }
        ]
    }
    vectors_only = {
        "vulnerabilities": [
            {
                "id": "PYSEC-1",
                "primary": {
                    "id": "PYSEC-1",
                    "source": "PYSEC",
                    "severity": {"label": None},
                },
            }
        ]
    }

    assert opa.deny("block_malware", mal)[0]["message"] == "malicious package"
    assert opa.deny("block_severe", high)[0]["message"] == "HIGH severity vulnerability"
    assert opa.deny("block_malware", high) == ()
    assert opa.deny("block_severe", low) == ()
    assert opa.deny("block_severe", vectors_only) == ()
    assert opa.deny("block_severe", {"vulnerabilities": []}) == ()


def test_a_draft_compile_error_row_matches_the_authors_text(opa: OpaClient) -> None:
    body = "deny contains x if {\n    x := nope\n}\n"

    with pytest.raises(RegoCompileError) as caught:
        validate_body(opa, "draft", body)

    assert [error.row for error in caught.value.errors] == [2]
    assert "scratch/draft" not in opa.list_policies()


def test_a_body_with_its_own_package_is_refused_by_opa_too(opa: OpaClient) -> None:
    # Backstop: the form's regex is the first line of defence, OPA the second.
    with pytest.raises(RegoCompileError):
        validate_body(opa, "draft", "package other\ndeny := set()\n")


@pytest.mark.django_db
def test_a_policy_that_errors_at_runtime_fails_the_whole_check(opa: OpaClient) -> None:
    Policy.objects.create(
        name="divides",
        body="deny contains x if { x := 1 / count(input.vulnerabilities) }\n",
    )
    subject = PackageSubject(ecosystem="PyPI", name="clean", version="1.0")
    active = prepare(opa)

    # No vulnerabilities means count is 0, so the division fails inside OPA.
    with pytest.raises(PolicyFailedError) as caught:
        check_package(opa, active, subject, [])

    assert caught.value.name == "divides"


def stored(osv_id: str, aliases: list[str], label: str | None = None) -> None:
    """A stored PyPI record, with a GHSA-style severity label when given."""
    raw: dict[str, Any] = {
        "id": osv_id,
        "aliases": aliases,
        "affected": [{"package": {"ecosystem": "PyPI", "name": "django"}}],
    }
    if label:
        raw["database_specific"] = {"severity": label}
    Advisory.objects.create(osv_id=osv_id, modified="2024-01-01T00:00:00Z", raw=raw)


@pytest.mark.django_db
def test_the_seeded_policies_find_the_right_advisories_on_the_real_opa(
    opa: OpaClient,
) -> None:
    stored("GHSA-high", ["CVE-1"], "HIGH")
    stored("GHSA-low", ["CVE-2"], "LOW")
    stored("MAL-1", [])
    catalog = vulnerability_catalog()

    severe = preview_impact(
        opa, Policy.objects.get(name="block_severe").body, catalog, cap=100, seconds=30
    )
    malware = preview_impact(
        opa, Policy.objects.get(name="block_malware").body, catalog, cap=100, seconds=30
    )

    assert [(r.id, r.reasons[0]["message"]) for r in severe.rows] == [
        ("CVE-1", "HIGH severity vulnerability")
    ]
    assert [r.id for r in malware.rows] == ["MAL-1"]
    assert severe.rows[0].packages == ("django",)
    assert "impact_" not in " ".join(opa.list_policies())


@pytest.mark.django_db
def test_a_runtime_error_in_a_draft_fails_the_impact_on_the_real_opa(
    opa: OpaClient,
) -> None:
    stored("GHSA-high", [], "HIGH")
    body = "deny contains x if { x := 1 / (count(input.vulnerabilities) - 1) }\n"

    with pytest.raises(ImpactEvaluationError) as caught:
        preview_impact(opa, body, vulnerability_catalog(), cap=100, seconds=30)

    assert caught.value.vulnerability == "GHSA-high"

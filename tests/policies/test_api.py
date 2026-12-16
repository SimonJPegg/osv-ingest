import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from django.urls import reverse
from pytest import MonkeyPatch
from rest_framework.test import APIClient

from advisories.models import Advisory
from policies.models import Policy
from tests.policies.fake_opa import fake_opa, session_for, unreachable


def store(osv_id: str, aliases: list[str], **fields: Any) -> Advisory:
    """A stored record affecting django from 3.0 up to, not including, 3.0.7."""
    events = [{"introduced": "3.0"}, {"fixed": "3.0.7"}]
    affected = [
        {
            "package": {"ecosystem": "PyPI", "name": "django"},
            "ranges": [{"type": "ECOSYSTEM", "events": events}],
            "versions": ["3.0.1", "3.0.2"],
        }
    ]
    raw = {"id": osv_id, "aliases": aliases, "affected": affected, **fields}
    return Advisory.objects.create(
        osv_id=osv_id, modified=datetime(2024, 1, 1, tzinfo=UTC), raw=raw
    )


def wire(
    monkeypatch: MonkeyPatch,
    denials: dict[str, list[Any] | None] | None = None,
    handler: Callable[[httpx.Request], httpx.Response] | None = None,
) -> list[dict[str, Any]]:
    """Point the views at a fake OPA; return the inputs it is asked to evaluate."""
    seen: list[dict[str, Any]] = []
    inner = handler or fake_opa({}, denials)

    def spying(request: httpx.Request) -> httpx.Response:
        if request.url.path.startswith("/v1/data/"):
            seen.append(json.loads(request.content)["input"])
        return inner(request)

    monkeypatch.setattr("policies.views.opa_session", session_for(spying))
    return seen


def get(url_name: str, *args: str) -> Any:
    """An anonymous GET through the real URL configuration."""
    return APIClient().get(reverse(url_name, args=args), HTTP_ACCEPT="application/json")


def post(body: Any) -> Any:
    """An anonymous JSON POST to the batch route."""
    return APIClient().post(reverse("policy-packages"), body, format="json")


def test_the_routes_live_under_api_v1_policy() -> None:
    assert reverse("policy-package", args=["django", "3.0.6"]) == (
        "/api/v1/policy/packages/pypi/django/3.0.6/"
    )
    assert reverse("policy-packages") == "/api/v1/policy/packages/"
    assert (
        reverse("policy-advisory", args=["CVE-1"]) == "/api/v1/policy/advisories/CVE-1/"
    )


@pytest.mark.django_db
def test_a_blocked_package_returns_200_with_the_reasons(
    monkeypatch: MonkeyPatch,
) -> None:
    store("GHSA-aaaa", ["CVE-2020-1"], database_specific={"severity": "HIGH"})
    reason = {"vulnerability": "CVE-2020-1", "record": "GHSA-aaaa", "message": "HIGH"}
    wire(monkeypatch, {"block_severe": [reason]})

    response = get("policy-package", "Django", "3.0.6")

    assert response.status_code == 200
    body = response.json()
    assert body["blocked"] is True
    assert body["package"] == {
        "ecosystem": "PyPI",
        "name": "django",
        "version": "3.0.6",
    }
    assert body["policies"] == [
        {"name": "block_malware", "blocked": False, "reasons": []},
        {"name": "block_severe", "blocked": True, "reasons": [reason]},
    ]


@pytest.mark.django_db
def test_a_clean_package_is_allowed(monkeypatch: MonkeyPatch) -> None:
    store("GHSA-aaaa", ["CVE-2020-1"])
    wire(monkeypatch)

    response = get("policy-package", "django", "3.0.7")

    assert response.status_code == 200
    assert response.json()["blocked"] is False


@pytest.mark.django_db
def test_policies_see_the_input_the_builder_made(monkeypatch: MonkeyPatch) -> None:
    store("GHSA-aaaa", ["CVE-2020-1"], database_specific={"severity": "HIGH"})
    seen = wire(monkeypatch)

    get("policy-package", "django", "3.0.1")

    assert len(seen) == 2  # one evaluation per enabled seeded policy
    document = seen[0]
    assert document["package"]["name"] == "django"
    primary = document["vulnerabilities"][0]["primary"]
    assert (primary["id"], primary["severity"]["label"]) == ("GHSA-aaaa", "HIGH")
    # Trimmed to the version asked about: 3.0.2 is listed but didn't hit.
    assert primary["matched"][0]["versions"] == ["3.0.1"]


@pytest.mark.django_db
def test_disabling_a_policy_stops_it_being_evaluated(monkeypatch: MonkeyPatch) -> None:
    Policy.objects.filter(name="block_severe").update(enabled=False)
    wire(monkeypatch)

    body = get("policy-package", "django", "3.0.6").json()

    assert [p["name"] for p in body["policies"]] == ["block_malware"]


@pytest.mark.django_db
def test_an_invalid_version_is_400(monkeypatch: MonkeyPatch) -> None:
    wire(monkeypatch)

    assert get("policy-package", "django", "latest").status_code == 400


@pytest.mark.django_db
def test_opa_down_is_503_never_an_allow(monkeypatch: MonkeyPatch) -> None:
    wire(monkeypatch, handler=unreachable)

    response = get("policy-package", "django", "3.0.6")

    assert response.status_code == 503
    assert response.json() == {"detail": "the policy engine is unavailable"}


@pytest.mark.django_db
def test_a_broken_stored_policy_is_500_naming_it_without_rego(
    monkeypatch: MonkeyPatch,
) -> None:
    Policy.objects.create(name="block_low", body="BROKEN\n")
    wire(monkeypatch)

    response = get("policy-package", "django", "3.0.6")

    assert response.status_code == 500
    assert response.json() == {"detail": "policy block_low does not compile"}


@pytest.mark.django_db
def test_a_policy_failing_at_runtime_is_500_naming_it(monkeypatch: MonkeyPatch) -> None:
    wire(monkeypatch, {"block_severe": None})

    response = get("policy-package", "django", "3.0.6")

    assert response.status_code == 500
    assert response.json() == {"detail": "policy block_severe failed during evaluation"}


@pytest.mark.django_db
def test_an_unreadable_record_is_500(monkeypatch: MonkeyPatch) -> None:
    Advisory.objects.create(
        osv_id="GHSA-broken",
        modified=datetime(2024, 1, 1, tzinfo=UTC),
        raw={
            "affected": [
                {"package": {"ecosystem": "PyPI", "name": "django"}, "versions": [1]}
            ]
        },
    )
    wire(monkeypatch)

    response = get("policy-package", "django", "3.0.6")

    assert response.status_code == 500
    assert response.json() == {"detail": "a stored record could not be read"}


@pytest.mark.django_db
def test_an_advisory_check_has_no_package_and_lists_vulnerabilities(
    monkeypatch: MonkeyPatch,
) -> None:
    store("GHSA-aaaa", ["CVE-2020-1"])
    seen = wire(monkeypatch, {"block_severe": [{"message": "x"}]})

    response = get("policy-advisory", "CVE-2020-1")

    assert response.status_code == 200
    body = response.json()
    assert (body["id"], body["blocked"], body["vulnerabilities"]) == (
        "CVE-2020-1",
        True,
        ["CVE-2020-1"],
    )
    assert seen[0]["package"] is None


@pytest.mark.django_db
def test_an_unknown_advisory_is_404_without_touching_opa(
    monkeypatch: MonkeyPatch,
) -> None:
    wire(monkeypatch, handler=unreachable)

    assert get("policy-advisory", "CVE-0000-0").status_code == 404


@pytest.mark.django_db
def test_a_batch_has_results_in_order_and_a_summary(monkeypatch: MonkeyPatch) -> None:
    store("GHSA-aaaa", ["CVE-2020-1"])
    wire(monkeypatch, {"block_severe": [{"message": "x"}]})

    response = post(
        {
            "packages": [
                {"ecosystem": "PyPI", "name": "django", "version": "3.0.6"},
                {"ecosystem": "PyPI", "name": "flask", "version": "1.0"},
                {"ecosystem": "PyPI", "name": "django", "version": "nope"},
                {"ecosystem": "npm", "name": "left-pad", "version": "1.0.0"},
            ]
        }
    )

    assert response.status_code == 200
    body = response.json()
    # django and flask are evaluated against the same fake, which denies for everyone.
    assert [bool(r.get("blocked")) for r in body["results"]] == [
        True,
        True,
        False,
        False,
    ]
    assert body["results"][2] == {
        "package": {"ecosystem": "PyPI", "name": "django", "version": "nope"},
        "error": "version is not a valid PEP 440 version",
    }
    assert body["results"][3]["error"] == "only the PyPI ecosystem is supported"
    assert body["summary"] == {
        "total": 4,
        "blocked": 2,
        "errors": 2,
        "by_policy": {"block_severe": 2},
    }


@pytest.mark.django_db
@pytest.mark.parametrize(
    "body",
    [
        {},
        {"packages": []},
        {"packages": "django"},
        {"packages": [{"name": "django"}]},
        {"packages": [{"ecosystem": "PyPI", "name": "d", "version": "1"}] * 101},
    ],
)
def test_a_malformed_or_oversized_batch_is_400(
    monkeypatch: MonkeyPatch, body: Any
) -> None:
    wire(monkeypatch)

    assert post(body).status_code == 400


@pytest.mark.django_db
def test_a_batch_of_exactly_the_cap_is_accepted(monkeypatch: MonkeyPatch) -> None:
    wire(monkeypatch)
    item = {"ecosystem": "PyPI", "name": "flask", "version": "1.0"}

    response = post({"packages": [item] * 100})

    assert response.status_code == 200
    assert response.json()["summary"]["total"] == 100


@pytest.mark.django_db
def test_a_batch_with_opa_down_is_503(monkeypatch: MonkeyPatch) -> None:
    wire(monkeypatch, handler=unreachable)
    item = {"ecosystem": "PyPI", "name": "flask", "version": "1.0"}

    assert post({"packages": [item]}).status_code == 503


@pytest.mark.django_db
def test_a_batch_reconciles_opa_once(monkeypatch: MonkeyPatch) -> None:
    listed: list[str] = []
    inner = fake_opa({})

    def counting(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            listed.append(request.url.path)
        return inner(request)

    wire(monkeypatch, handler=counting)
    item = {"ecosystem": "PyPI", "name": "flask", "version": "1.0"}

    post({"packages": [item] * 5})

    assert listed == ["/v1/policies"]

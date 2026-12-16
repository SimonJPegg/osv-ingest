import json
from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Any

import pytest
from django.contrib.auth.models import Permission, User
from django.test import Client
from django.urls import reverse
from pytest import MonkeyPatch

from policies.opa import OpaClient
from tests.policies.fake_opa import fake_opa, session_for, unreachable
from tests.policies.test_impact import entries, opa_blocking


def staff_client(client: Client, superuser: bool = True) -> Client:
    """A logged-in staff user; a plain staff user has no policy permissions."""
    user = User.objects.create_user("s", password="pw", is_staff=True)  # noqa: S106
    user.is_superuser = superuser
    user.save()
    client.force_login(user)
    return client


def send(client: Client, name: str, payload: Any) -> Any:
    """POST JSON to one of the preview endpoints."""
    return client.post(
        reverse(f"admin:policies_policy_preview_{name}"),
        data=json.dumps(payload),
        content_type="application/json",
    )


def use_opa(
    monkeypatch: MonkeyPatch, handler: Callable[..., Any]
) -> Callable[[], AbstractContextManager[OpaClient]]:
    """Point the preview's OPA at a fake."""
    session = session_for(handler)
    monkeypatch.setattr("policies.preview_views.opa_session", session)
    return session


@pytest.mark.django_db
def test_get_is_not_allowed(client: Client, monkeypatch: MonkeyPatch) -> None:
    impact_catalog(monkeypatch, ("a",))

    response = staff_client(client).get(reverse("admin:policies_policy_preview_impact"))

    assert response.status_code == 405


@pytest.mark.django_db
def test_an_anonymous_visitor_is_sent_to_log_in(
    client: Client, monkeypatch: MonkeyPatch
) -> None:
    impact_catalog(monkeypatch, ("a",))
    use_opa(monkeypatch, fake_opa({}))

    response = send(client, "impact", {"body": "deny := set()"})

    assert response.status_code == 302
    assert "/admin/login/" in response["Location"]


@pytest.mark.django_db
def test_the_change_permission_is_enough(
    client: Client, monkeypatch: MonkeyPatch
) -> None:
    impact_catalog(monkeypatch, ("a",))
    use_opa(monkeypatch, fake_opa({}))
    staff = staff_client(client, superuser=False)
    user = User.objects.get(username="s")
    user.user_permissions.add(Permission.objects.get(codename="change_policy"))

    assert send(staff, "impact", {"body": "deny := set()"}).status_code == 200


@pytest.mark.django_db
@pytest.mark.parametrize("payload", [{"body": 5}, {"body": "x" * 50_001}, [1, 2]])
def test_impact_rejects_other_bad_bodies(
    client: Client, monkeypatch: MonkeyPatch, payload: Any
) -> None:
    impact_catalog(monkeypatch, ("a",))

    assert send(staff_client(client), "impact", payload).status_code == 400


@pytest.mark.django_db
def test_a_body_that_is_not_json_is_400(client: Client) -> None:
    response = staff_client(client).post(
        reverse("admin:policies_policy_preview_impact"),
        data="{not json",
        content_type="application/json",
    )

    assert response.status_code == 400


def impact_catalog(monkeypatch: MonkeyPatch, ids: tuple[str, ...]) -> None:
    """Replace the catalog with simple GHSA groups, so no records are stored."""
    monkeypatch.setattr(
        "policies.preview_views.vulnerability_catalog", lambda: entries(len(ids))
    )


@pytest.mark.django_db
def test_impact_returns_the_blocked_rows(
    client: Client, monkeypatch: MonkeyPatch
) -> None:
    impact_catalog(monkeypatch, ("a", "b", "c"))
    use_opa(monkeypatch, opa_blocking({"GHSA-1"}))

    response = send(staff_client(client), "impact", {"body": "deny := set()"})

    assert response.status_code == 200
    body = response.json()
    assert [r["id"] for r in body["rows"]] == ["GHSA-1"]
    assert (body["scanned"], body["total"]) == (3, 3)
    assert (body["capped"], body["timed_out"]) == (False, False)


@pytest.mark.django_db
def test_impact_uses_the_configured_cap(
    client: Client, monkeypatch: MonkeyPatch, settings: Any
) -> None:
    settings.POLICY_IMPACT_ROW_CAP = 2
    impact_catalog(monkeypatch, tuple("abcde"))
    use_opa(monkeypatch, opa_blocking({f"GHSA-{n}" for n in range(5)}))

    body = send(staff_client(client), "impact", {"body": "deny := set()"}).json()

    assert (len(body["rows"]), body["capped"]) == (2, True)


@pytest.mark.django_db
def test_impact_reports_a_runtime_error_as_422_naming_the_advisory(
    client: Client, monkeypatch: MonkeyPatch
) -> None:
    impact_catalog(monkeypatch, ("a", "b"))
    use_opa(monkeypatch, opa_blocking(set(), broken={"GHSA-1"}))

    response = send(staff_client(client), "impact", {"body": "deny := set()"})

    assert response.status_code == 422
    assert "GHSA-1" in response.json()["errors"][0]["message"]


@pytest.mark.django_db
def test_impact_compile_errors_are_400_with_rows(
    client: Client, monkeypatch: MonkeyPatch
) -> None:
    impact_catalog(monkeypatch, ("a",))
    use_opa(monkeypatch, fake_opa({}))

    response = send(staff_client(client), "impact", {"body": "a := 1\nBROKEN\n"})

    assert response.status_code == 400
    assert response.json() == {"errors": [{"message": "rego_parse_error", "row": 2}]}


@pytest.mark.django_db
def test_impact_with_opa_down_is_503(client: Client, monkeypatch: MonkeyPatch) -> None:
    impact_catalog(monkeypatch, ("a",))
    use_opa(monkeypatch, unreachable)

    response = send(staff_client(client), "impact", {"body": "deny := set()"})

    assert response.status_code == 503


@pytest.mark.django_db
@pytest.mark.parametrize("payload", [{}, {"body": ""}, {"body": "package x\nd := 1"}])
def test_impact_rejects_a_bad_body_before_any_work(
    client: Client, monkeypatch: MonkeyPatch, payload: Any
) -> None:
    def explode() -> None:
        pytest.fail("the catalog must not be built")

    monkeypatch.setattr("policies.preview_views.vulnerability_catalog", explode)

    assert send(staff_client(client), "impact", payload).status_code == 400


@pytest.mark.django_db
def test_impact_needs_the_permission(client: Client, monkeypatch: MonkeyPatch) -> None:
    impact_catalog(monkeypatch, ("a",))
    use_opa(monkeypatch, fake_opa({}))

    staff = staff_client(client, superuser=False)

    assert send(staff, "impact", {"body": "deny := set()"}).status_code == 403

from collections.abc import Callable
from contextlib import AbstractContextManager

import pytest
from django.contrib.auth.models import User
from django.contrib.messages import get_messages
from django.test import Client
from django.urls import reverse
from pytest import MonkeyPatch

from policies.models import Policy
from policies.opa import OpaClient
from tests.policies.fake_opa import fake_opa, session_for, unreachable


@pytest.fixture
def staff(client: Client) -> Client:
    """A logged-in superuser (local: the project has no shared fixtures)."""
    user = User.objects.create_superuser("root", password="pw")  # noqa: S106
    client.force_login(user)
    return client


def wire(
    monkeypatch: MonkeyPatch, handler: Callable
) -> Callable[[], AbstractContextManager[OpaClient]]:
    """Point both the form and the admin at a fake OPA."""
    session = session_for(handler)
    monkeypatch.setattr("policies.forms.opa_session", session)
    monkeypatch.setattr("policies.admin.opa_session", session)
    return session


@pytest.mark.django_db
def test_adding_a_policy_installs_it_after_commit(
    staff: Client, monkeypatch: MonkeyPatch, django_capture_on_commit_callbacks
) -> None:
    store: dict[str, str] = {}
    wire(monkeypatch, fake_opa(store))

    with django_capture_on_commit_callbacks(execute=True):
        response = staff.post(
            reverse("admin:policies_policy_add"),
            {"name": "mine", "body": "deny := set()\n", "enabled": "on"},
        )

    assert response.status_code == 302
    assert store["policies/mine"] == "package policies.mine\ndeny := set()"


@pytest.mark.django_db
def test_nothing_is_pushed_before_the_transaction_commits(
    staff: Client, monkeypatch: MonkeyPatch, django_capture_on_commit_callbacks
) -> None:
    store: dict[str, str] = {}
    wire(monkeypatch, fake_opa(store))

    with django_capture_on_commit_callbacks(execute=False):
        staff.post(
            reverse("admin:policies_policy_add"),
            {"name": "mine", "body": "deny := set()\n", "enabled": "on"},
        )

    assert Policy.objects.filter(name="mine").exists()
    assert "policies/mine" not in store


@pytest.mark.django_db
def test_a_broken_policy_is_not_saved(staff: Client, monkeypatch: MonkeyPatch) -> None:
    wire(monkeypatch, fake_opa({}))

    response = staff.post(
        reverse("admin:policies_policy_add"),
        {"name": "mine", "body": "BROKEN\n", "enabled": "on"},
    )

    assert response.status_code == 200
    assert not Policy.objects.filter(name="mine").exists()


@pytest.mark.django_db
def test_disabling_a_policy_removes_it_from_opa(
    staff: Client, monkeypatch: MonkeyPatch, django_capture_on_commit_callbacks
) -> None:
    store = {"policies/block_malware": "package policies.block_malware\n"}
    wire(monkeypatch, fake_opa(store))
    policy = Policy.objects.get(name="block_malware")

    with django_capture_on_commit_callbacks(execute=True):
        staff.post(
            reverse("admin:policies_policy_change", args=[policy.pk]),
            {"description": "", "body": policy.body},  # enabled omitted: unchecked
        )

    assert "policies/block_malware" not in store


@pytest.mark.django_db
def test_deleting_a_policy_removes_it_from_opa(
    staff: Client, monkeypatch: MonkeyPatch, django_capture_on_commit_callbacks
) -> None:
    store = {"policies/block_malware": "package policies.block_malware\n"}
    wire(monkeypatch, fake_opa(store))
    policy = Policy.objects.get(name="block_malware")

    with django_capture_on_commit_callbacks(execute=True):
        staff.post(
            reverse("admin:policies_policy_delete", args=[policy.pk]), {"post": "yes"}
        )

    assert "policies/block_malware" not in store


@pytest.mark.django_db
def test_a_failed_push_warns_but_keeps_the_saved_row(
    staff: Client, monkeypatch: MonkeyPatch, django_capture_on_commit_callbacks
) -> None:
    wire(monkeypatch, fake_opa({}))
    monkeypatch.setattr("policies.admin.opa_session", session_for(unreachable))

    with django_capture_on_commit_callbacks(execute=True):
        response = staff.post(
            reverse("admin:policies_policy_add"),
            {"name": "mine", "body": "deny := set()\n", "enabled": "on"},
        )

    warnings = [str(m) for m in get_messages(response.wsgi_request)]
    assert Policy.objects.filter(name="mine").exists()
    assert any("OPA was not updated" in w for w in warnings)


@pytest.mark.django_db
def test_the_name_is_read_only_once_saved(staff: Client) -> None:
    policy = Policy.objects.get(name="block_malware")

    response = staff.get(reverse("admin:policies_policy_change", args=[policy.pk]))

    assert "name" in response.context["adminform"].readonly_fields


@pytest.mark.django_db
def test_bulk_delete_removes_policies_from_opa(
    staff: Client, monkeypatch: MonkeyPatch, django_capture_on_commit_callbacks
) -> None:
    store = {"policies/block_malware": "package policies.block_malware\n"}
    wire(monkeypatch, fake_opa(store))
    chosen = [str(p.pk) for p in Policy.objects.filter(name="block_malware")]

    with django_capture_on_commit_callbacks(execute=True):
        staff.post(
            reverse("admin:policies_policy_changelist"),
            {"action": "delete_selected", "_selected_action": chosen, "post": "yes"},
        )

    assert not Policy.objects.filter(name="block_malware").exists()
    assert "policies/block_malware" not in store


@pytest.mark.django_db
def test_editing_a_policy_into_a_broken_body_is_refused(
    staff: Client, monkeypatch: MonkeyPatch
) -> None:
    wire(monkeypatch, fake_opa({}))
    policy = Policy.objects.get(name="block_malware")
    original = policy.body

    response = staff.post(
        reverse("admin:policies_policy_change", args=[policy.pk]),
        {"description": "", "body": "BROKEN\n", "enabled": "on"},
    )

    policy.refresh_from_db()
    assert response.status_code == 200
    assert policy.body == original


@pytest.mark.django_db
def test_editing_with_opa_down_is_refused(
    staff: Client, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setattr("policies.forms.opa_session", session_for(unreachable))
    policy = Policy.objects.get(name="block_malware")

    response = staff.post(
        reverse("admin:policies_policy_change", args=[policy.pk]),
        {"description": "", "body": "deny := set()\n", "enabled": "on"},
    )

    assert response.status_code == 200
    assert "OPA is unreachable" in response.content.decode()

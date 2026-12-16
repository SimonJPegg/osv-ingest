import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from pytest import MonkeyPatch

from policies.models import Policy
from policies.rego import has_package_line
from tests.policies.fake_opa import fake_opa, session_for, unreachable


@pytest.mark.django_db
def test_both_starter_policies_exist_and_are_enabled() -> None:
    seeded = Policy.objects.filter(name__in=["block_malware", "block_severe"])

    assert {p.name: p.enabled for p in seeded} == {
        "block_malware": True,
        "block_severe": True,
    }


@pytest.mark.django_db
@pytest.mark.parametrize("name", ["block_malware", "block_severe"])
def test_seeds_define_deny_and_set_no_package(name: str) -> None:
    body = Policy.objects.get(name=name).body

    assert "deny contains reason if" in body
    assert not has_package_line(body)


@pytest.mark.django_db
def test_sync_policies_pushes_the_seeds(
    monkeypatch: MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    store: dict[str, str] = {}
    monkeypatch.setattr(
        "policies.management.commands.sync_policies.opa_session",
        session_for(fake_opa(store)),
    )

    call_command("sync_policies")

    assert set(store) == {"policies/block_malware", "policies/block_severe"}
    assert "pushed 2, deleted 0, unchanged 0" in capsys.readouterr().out


@pytest.mark.django_db
def test_sync_policies_fails_clearly_when_opa_is_down(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setattr(
        "policies.management.commands.sync_policies.opa_session",
        session_for(unreachable),
    )

    with pytest.raises(CommandError, match="OPA is unavailable"):
        call_command("sync_policies")


@pytest.mark.django_db
def test_sync_policies_names_a_policy_that_does_not_compile(
    monkeypatch: MonkeyPatch,
) -> None:
    Policy.objects.create(name="block_low", body="BROKEN\n")
    monkeypatch.setattr(
        "policies.management.commands.sync_policies.opa_session",
        session_for(fake_opa({})),
    )

    with pytest.raises(CommandError, match="policy block_low does not compile"):
        call_command("sync_policies")

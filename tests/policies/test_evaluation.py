import pytest

from policies.evaluation import check_advisory, check_package, prepare
from policies.exceptions import (
    OpaEvaluationError,
    OpaUnavailableError,
    PolicyBrokenError,
    PolicyFailedError,
    RegoError,
)
from policies.inputs import PackageSubject
from policies.models import Policy
from tests.policies.builders import group
from tests.policies.fake_opa import client_for, fake_opa, unreachable


def subject() -> PackageSubject:
    """The package version every check here asks about."""
    return PackageSubject(ecosystem="PyPI", name="django", version="3.0.6")


def only(*names: str) -> None:
    """Leave exactly these policies enabled, because the seeds exist in every test."""
    Policy.objects.exclude(name__in=names).delete()
    for name in names:
        Policy.objects.get_or_create(name=name, defaults={"body": "deny := set()\n"})


@pytest.mark.django_db
def test_prepare_reconciles_and_returns_the_enabled_names() -> None:
    only("b_policy", "a_policy")
    store: dict[str, str] = {}

    active = prepare(client_for(fake_opa(store)))

    assert active == ("a_policy", "b_policy")
    assert set(store) == {"policies/a_policy", "policies/b_policy"}


@pytest.mark.django_db
def test_prepare_leaves_out_disabled_policies() -> None:
    only("on")
    Policy.objects.create(name="off", body="deny := set()\n", enabled=False)

    assert prepare(client_for(fake_opa({}))) == ("on",)


@pytest.mark.django_db
def test_prepare_names_a_stored_policy_that_does_not_compile() -> None:
    only()
    Policy.objects.create(name="block_low", body="a := 1\nBROKEN\n")

    with pytest.raises(PolicyBrokenError) as caught:
        prepare(client_for(fake_opa({})))

    assert caught.value.name == "block_low"
    assert str(caught.value) == "policy block_low does not compile"
    # Rows are the author's: OPA saw BROKEN on line 3, behind the header.
    assert caught.value.errors == (RegoError(message="rego_parse_error", row=2),)


@pytest.mark.django_db
def test_prepare_fails_when_opa_is_down() -> None:
    with pytest.raises(OpaUnavailableError):
        prepare(client_for(unreachable))


def test_a_package_is_blocked_when_any_policy_denies() -> None:
    reason = {"vulnerability": "CVE-1", "message": "nope"}
    client = client_for(fake_opa({}, {"block_a": [reason], "block_b": []}))

    verdict = check_package(client, ["block_a", "block_b"], subject(), [group()])

    assert verdict.blocked is True
    assert [(p.name, p.blocked) for p in verdict.policies] == [
        ("block_a", True),
        ("block_b", False),
    ]
    assert verdict.policies[0].reasons == (reason,)


def test_a_package_is_allowed_when_no_policy_denies() -> None:
    client = client_for(fake_opa({}))

    verdict = check_package(client, ["block_a"], subject(), [group()])

    assert (verdict.blocked, verdict.package) == (False, subject())
    assert verdict.policies[0].reasons == ()


def test_reasons_are_returned_as_the_policy_wrote_them() -> None:
    reason = {"anything": ["goes", 1, None], "message": "free form"}
    client = client_for(fake_opa({}, {"p": [reason]}))

    verdict = check_package(client, ["p"], subject(), [])

    assert verdict.policies[0].reasons == (reason,)


def test_policies_are_evaluated_in_name_order() -> None:
    client = client_for(fake_opa({}))

    verdict = check_package(client, ["zed", "alpha"], subject(), [])

    assert [p.name for p in verdict.policies] == ["alpha", "zed"]


def test_with_no_active_policies_nothing_is_blocked() -> None:
    verdict = check_package(client_for(fake_opa({})), [], subject(), [group()])

    assert (verdict.blocked, verdict.policies) == (False, ())


def test_a_policy_that_fails_at_runtime_fails_the_check_and_is_named() -> None:
    client = client_for(fake_opa({}, {"ok": [], "divides": None}))

    with pytest.raises(PolicyFailedError) as caught:
        check_package(client, ["ok", "divides"], subject(), [group()])

    assert caught.value.name == "divides"
    assert isinstance(caught.value, OpaEvaluationError)


def test_a_check_fails_when_opa_goes_away_mid_request() -> None:
    with pytest.raises(OpaUnavailableError):
        check_package(client_for(unreachable), ["p"], subject(), [group()])


def test_an_advisory_verdict_lists_the_vulnerabilities_it_covered() -> None:
    client = client_for(fake_opa({}, {"block_a": [{"message": "x"}]}))

    verdict = check_advisory(client, ["block_a"], "GHSA-1", (group(),))

    assert (verdict.id, verdict.blocked) == ("GHSA-1", True)
    assert verdict.vulnerabilities == ("CVE-1",)

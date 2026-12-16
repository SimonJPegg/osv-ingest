import pytest

from policies.exceptions import OpaUnavailableError, RegoCompileError, RegoError
from policies.models import Policy
from policies.services import reconcile, validate_body
from tests.policies.fake_opa import client_for, fake_opa, unreachable


def test_validate_body_installs_under_scratch_then_removes_it() -> None:
    store: dict[str, str] = {}
    seen: list[set[str]] = []
    handler = fake_opa(store)

    def spying(request):
        response = handler(request)
        seen.append(set(store))
        return response

    validate_body(client_for(spying), "draft", "deny := set()\n")

    assert {"scratch/draft"} in seen
    assert store == {}


def test_validate_body_reports_rows_in_the_authors_text() -> None:
    body = "a := 1\nBROKEN\n"

    with pytest.raises(RegoCompileError) as caught:
        validate_body(client_for(fake_opa({})), "draft", body)

    # OPA saw the header on line 1, so BROKEN was its line 3; the author sees line 2.
    assert caught.value.errors == (RegoError(message="rego_parse_error", row=2),)


def test_validate_body_leaves_nothing_behind_on_a_compile_error() -> None:
    store: dict[str, str] = {}

    with pytest.raises(RegoCompileError):
        validate_body(client_for(fake_opa(store)), "draft", "BROKEN")

    assert store == {}


def test_validate_body_fails_when_opa_is_down() -> None:
    with pytest.raises(OpaUnavailableError):
        validate_body(client_for(unreachable), "draft", "deny := set()")


@pytest.mark.django_db
def test_reconcile_pushes_enabled_policies_with_the_header() -> None:
    Policy.objects.all().delete()
    Policy.objects.create(name="one", body="deny := set()\n")
    store: dict[str, str] = {}

    report = reconcile(client_for(fake_opa(store)))

    assert store == {"policies/one": "package policies.one\ndeny := set()\n"}
    assert report.pushed == ("policies/one",)


@pytest.mark.django_db
def test_reconcile_is_idempotent() -> None:
    Policy.objects.all().delete()
    Policy.objects.create(name="one", body="deny := set()\n")
    client = client_for(fake_opa({}))
    reconcile(client)

    report = reconcile(client)

    assert (report.pushed, report.deleted, report.unchanged) == ((), (), 1)


@pytest.mark.django_db
def test_reconcile_repairs_a_policy_whose_text_differs() -> None:
    Policy.objects.all().delete()
    Policy.objects.create(name="one", body="deny := set()\n")
    store = {"policies/one": "package policies.one\nstale := 1\n"}

    reconcile(client_for(fake_opa(store)))

    assert store["policies/one"] == "package policies.one\ndeny := set()\n"


@pytest.mark.django_db
def test_reconcile_removes_disabled_policies_and_extras_under_our_prefix() -> None:
    Policy.objects.all().delete()
    Policy.objects.create(name="off", body="deny := set()\n", enabled=False)
    store = {
        "policies/off": "package policies.off\n",
        "policies/gone": "package policies.gone\n",
        "other/keep": "package other\n",
    }

    report = reconcile(client_for(fake_opa(store)))

    assert set(store) == {"other/keep"}
    assert report.deleted == ("policies/gone", "policies/off")


@pytest.mark.django_db
def test_reconcile_fails_when_opa_is_down() -> None:
    with pytest.raises(OpaUnavailableError):
        reconcile(client_for(unreachable))

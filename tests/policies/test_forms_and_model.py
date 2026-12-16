import pytest
from pytest import MonkeyPatch

from policies.forms import PolicyForm
from tests.policies.fake_opa import fake_opa, session_for, unreachable


def form_for(monkeypatch: MonkeyPatch, handler, **overrides: str) -> PolicyForm:
    """Build a PolicyForm wired to a fake OPA."""
    monkeypatch.setattr("policies.forms.opa_session", session_for(handler))
    data = {"name": "mine", "body": "deny := set()\n", "enabled": "on"}
    return PolicyForm(data={**data, **overrides})


@pytest.mark.django_db
def test_a_valid_policy_passes(monkeypatch: MonkeyPatch) -> None:
    assert form_for(monkeypatch, fake_opa({})).is_valid()


@pytest.mark.django_db
def test_a_compile_error_is_shown_with_its_line(monkeypatch: MonkeyPatch) -> None:
    form = form_for(monkeypatch, fake_opa({}), body="a := 1\nBROKEN\n")

    assert not form.is_valid()
    assert form.errors["body"] == ["line 2: rego_parse_error"]


@pytest.mark.django_db
def test_a_package_line_is_rejected_without_asking_opa(
    monkeypatch: MonkeyPatch,
) -> None:
    form = form_for(monkeypatch, unreachable, body="package other\ndeny := set()\n")

    assert not form.is_valid()
    assert "Remove the package line" in form.errors["body"][0]


@pytest.mark.django_db
def test_an_unreachable_opa_blocks_the_save(monkeypatch: MonkeyPatch) -> None:
    form = form_for(monkeypatch, unreachable)

    assert not form.is_valid()
    assert "OPA is unreachable" in form.errors["body"][0]


@pytest.mark.django_db
@pytest.mark.parametrize("name", ["Bad", "1abc", "has-dash", "has space", ""])
def test_a_name_that_is_not_a_slug_is_rejected(
    monkeypatch: MonkeyPatch, name: str
) -> None:
    form = form_for(monkeypatch, fake_opa({}), name=name)

    assert not form.is_valid()
    assert "name" in form.errors


@pytest.mark.django_db
def test_a_duplicate_name_is_rejected(monkeypatch: MonkeyPatch) -> None:
    form = form_for(monkeypatch, fake_opa({}), name="block_malware")

    assert not form.is_valid()
    assert "name" in form.errors

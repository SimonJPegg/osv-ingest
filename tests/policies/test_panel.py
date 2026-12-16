import pytest
from django.contrib.auth.models import User
from django.contrib.staticfiles import finders
from django.test import Client
from django.urls import reverse

from policies.models import Policy


def logged_in(client: Client) -> Client:
    """A superuser session, local to each test."""
    client.force_login(User.objects.create_superuser("root", password="pw"))  # noqa: S106
    return client


@pytest.mark.django_db
@pytest.mark.parametrize("page", ["add", "change"])
def test_the_panel_and_its_warning_are_on_the_edit_pages(
    client: Client, page: str
) -> None:
    policy = Policy.objects.get(name="block_malware")
    args = [policy.pk] if page == "change" else []

    response = logged_in(client).get(
        reverse(f"admin:policies_policy_{page}", args=args)
    )

    html = response.content.decode()
    assert 'id="policy-preview"' in html
    assert "Impact on stored advisories" in html
    assert reverse("admin:policies_policy_preview_impact") in html
    assert 'data-role="impact-table"' in html
    assert "never match here" in html
    assert "Try it" not in html


@pytest.mark.django_db
def test_the_scripts_it_loads_exist() -> None:
    for path in ("policies/preview.js",):
        assert finders.find(path), path

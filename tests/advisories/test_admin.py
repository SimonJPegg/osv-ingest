from datetime import UTC, datetime

import pytest
from django.contrib.auth.models import User
from django.db import connection
from django.test import Client
from django.test.utils import CaptureQueriesContext
from django.urls import reverse

from advisories.models import Advisory, AdvisorySource

pytestmark = pytest.mark.django_db


def make_advisory(osv_id: str, *, withdrawn: bool = False) -> Advisory:
    """A stored advisory with one PyPI slice, the shape the sink leaves behind."""
    when = datetime(2026, 12, 1, tzinfo=UTC)
    advisory = Advisory.objects.create(
        osv_id=osv_id,
        modified=when,
        withdrawn=when if withdrawn else None,
        schema_version="1.9.0",
        raw={"id": osv_id},
    )
    AdvisorySource.objects.create(
        advisory=advisory, ecosystem="PyPI", modified=when, processor_version=1
    )
    return advisory


def query_count(client: Client, url: str) -> int:
    """How many queries one page load costs."""
    with CaptureQueriesContext(connection) as queries:
        assert client.get(url).status_code == 200
    return len(queries)


@pytest.mark.parametrize("name", ["advisory", "advisorysource"])
def test_changelists_render(admin_client: Client, name: str) -> None:
    make_advisory("GHSA-2m34-jcjv-45xf")
    response = admin_client.get(reverse(f"admin:advisories_{name}_changelist"))
    assert response.status_code == 200


def test_search_matches_an_osv_id_prefix(admin_client: Client) -> None:
    make_advisory("GHSA-2m34-jcjv-45xf")
    make_advisory("PYSEC-2020-1")
    response = admin_client.get(
        reverse("admin:advisories_advisory_changelist"), {"q": "GHSA-2m"}
    )
    shown = response.content.decode()
    assert "GHSA-2m34-jcjv-45xf" in shown
    assert "PYSEC-2020-1" not in shown


def test_withdrawn_filter_keeps_only_withdrawn(admin_client: Client) -> None:
    make_advisory("GHSA-live-0000-0000")
    make_advisory("GHSA-gone-0000-0000", withdrawn=True)
    response = admin_client.get(
        reverse("admin:advisories_advisory_changelist"), {"withdrawn__isempty": "0"}
    )
    shown = response.content.decode()
    assert "GHSA-gone-0000-0000" in shown
    assert "GHSA-live-0000-0000" not in shown


def test_advisory_page_lists_its_ecosystem_slices(admin_client: Client) -> None:
    advisory = make_advisory("GHSA-2m34-jcjv-45xf")
    response = admin_client.get(
        reverse("admin:advisories_advisory_change", args=[advisory.pk])
    )
    assert response.status_code == 200
    assert "PyPI" in response.content.decode()


@pytest.mark.parametrize(
    "route",
    [
        ("admin:advisories_advisory_add", []),
        ("admin:advisories_advisorysource_add", []),
    ],
)
def test_nothing_can_be_added(admin_client: Client, route: tuple[str, list]) -> None:
    name, args = route
    assert admin_client.get(reverse(name, args=args)).status_code == 403


def test_an_advisory_can_be_viewed_but_not_changed_or_deleted(
    admin_client: Client,
) -> None:
    advisory = make_advisory("GHSA-2m34-jcjv-45xf")
    change = reverse("admin:advisories_advisory_change", args=[advisory.pk])
    delete = reverse("admin:advisories_advisory_delete", args=[advisory.pk])
    assert admin_client.get(change).status_code == 200
    assert admin_client.post(change, {"osv_id": "X"}).status_code == 403
    assert admin_client.post(delete, {"post": "yes"}).status_code == 403
    assert Advisory.objects.filter(osv_id="GHSA-2m34-jcjv-45xf").exists()


def test_source_list_costs_the_same_queries_for_more_rows(
    admin_client: Client,
) -> None:
    url = reverse("admin:advisories_advisorysource_changelist")
    make_advisory("GHSA-0000-0000-0001")
    few = query_count(admin_client, url)
    for number in range(2, 12):
        make_advisory(f"GHSA-0000-0000-{number:04d}")
    assert query_count(admin_client, url) == few


def test_the_advisory_list_shows_when_each_row_was_last_written(
    client: Client,
) -> None:
    """A record that changed under us shows by its updated_at, not just modified."""
    client.force_login(User.objects.create_superuser("root", password="pw"))  # noqa: S106
    make_advisory("GHSA-1")

    html = client.get(reverse("admin:advisories_advisory_changelist")).content.decode()

    assert "column-updated_at" in html

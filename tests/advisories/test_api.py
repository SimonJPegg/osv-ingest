from datetime import UTC, datetime
from typing import Any

import pytest
from django.urls import reverse
from rest_framework.test import APIClient

from advisories.models import Advisory


def store(osv_id: str, aliases: list[str], **fields: Any) -> Advisory:
    """A stored record affecting django from 3.0 up to, not including, 3.0.7."""
    events = [{"introduced": "3.0"}, {"fixed": "3.0.7"}]
    affected = [
        {
            "package": {
                "ecosystem": "PyPI",
                "name": "django",
                "purl": "pkg:pypi/django",
            },
            "ranges": [{"type": "ECOSYSTEM", "events": events}],
        }
    ]
    raw = {"id": osv_id, "aliases": aliases, "affected": affected, **fields}
    return Advisory.objects.create(
        osv_id=osv_id,
        modified=datetime(2024, 1, 1, tzinfo=UTC),
        summary="a summary",
        raw=raw,
    )


def seed() -> None:
    """The Django CVE as the GHSA and PYSEC records describe it."""
    store(
        "GHSA-aaaa",
        ["CVE-2020-1", "PYSEC-2020-1"],
        database_specific={"severity": "MODERATE"},
        severity=[{"type": "CVSS_V3", "score": "CVSS:3.1/AV:N"}],
        references=[{"type": "FIX", "url": "https://example.test/fix"}],
    )
    store("PYSEC-2020-1", ["CVE-2020-1", "GHSA-aaaa"])


def get(url_name: str, *args: str, accept: str = "application/json") -> Any:
    """An anonymous GET through the real URL configuration."""
    return APIClient().get(reverse(url_name, args=args), HTTP_ACCEPT=accept)


def test_the_lookup_routes_live_under_api_v1_lookup() -> None:
    """Both URLs resolve by name, so a missing include fails here and not in prod."""
    assert (
        reverse("lookup-advisory", args=["CVE-1"]) == "/api/v1/lookup/advisories/CVE-1/"
    )
    path = reverse("lookup-package", args=["django", "3.0.6"])
    assert path == "/api/v1/lookup/packages/pypi/django/3.0.6/"


@pytest.mark.django_db
def test_an_id_returns_its_records_and_packages() -> None:
    """Asking by CVE shows both records, the primary, and the package."""
    seed()
    response = get("lookup-advisory", "CVE-2020-1")
    body = response.json()
    assert response.status_code == 200
    assert body["id"] == "CVE-2020-1"
    assert body["primary"] == "GHSA-aaaa"
    assert [r["id"] for r in body["records"]] == ["GHSA-aaaa", "PYSEC-2020-1"]
    assert body["packages"] == [
        {"ecosystem": "PyPI", "name": "django", "purl": "pkg:pypi/django"}
    ]


@pytest.mark.django_db
def test_a_record_carries_rank_severity_and_references() -> None:
    """The explanation data: source, rank, severity, and the links."""
    seed()
    record = get("lookup-advisory", "CVE-2020-1").json()["records"][0]
    assert (record["source"], record["rank"]) == ("GHSA", 2)
    assert record["severity"]["label"] == "MODERATE"
    assert record["severity"]["vectors"][0]["type"] == "CVSS_V3"
    assert record["references"] == [{"type": "FIX", "url": "https://example.test/fix"}]
    assert record["packages"][0]["ranges"][0]["events"][1] == {
        "kind": "fixed",
        "value": "3.0.7",
    }


@pytest.mark.django_db
def test_an_unknown_id_is_404_with_json() -> None:
    """Not found is a JSON error, not an HTML page."""
    response = get("lookup-advisory", "CVE-0000-0")
    assert response.status_code == 404
    assert response.json() == {"detail": "no record has this ID"}


@pytest.mark.django_db
def test_an_affected_version_returns_the_group_with_its_primary() -> None:
    """3.0.6 is inside the range: one vulnerability, GHSA primary, both listed."""
    seed()
    response = get("lookup-package", "Django", "3.0.6")
    body = response.json()
    assert response.status_code == 200
    assert body["package"] == {
        "ecosystem": "PyPI",
        "name": "django",
        "version": "3.0.6",
    }
    (vuln,) = body["vulnerabilities"]
    assert (vuln["id"], vuln["group"]) == ("CVE-2020-1", "CVE-2020-1")
    assert vuln["primary"]["id"] == "GHSA-aaaa"
    assert [r["id"] for r in vuln["records"]] == ["GHSA-aaaa", "PYSEC-2020-1"]
    assert vuln["primary"]["matched"][0]["ranges"][0]["type"] == "ECOSYSTEM"


@pytest.mark.django_db
def test_the_fixed_version_returns_an_empty_list() -> None:
    """No vulnerabilities is 200 with an empty list: the package is clear."""
    seed()
    response = get("lookup-package", "django", "3.0.7")
    assert response.status_code == 200
    assert response.json()["vulnerabilities"] == []


@pytest.mark.django_db
def test_an_invalid_version_is_400() -> None:
    """A version that isn't PEP 440 is the caller's mistake."""
    response = get("lookup-package", "django", "latest")
    assert response.status_code == 400
    assert response.json() == {"detail": "version is not a valid PEP 440 version"}


@pytest.mark.django_db
def test_a_stored_record_we_cannot_read_is_500_not_an_all_clear() -> None:
    """A security check must not answer 'clear' when a record couldn't be read."""
    Advisory.objects.create(
        osv_id="GHSA-broken",
        modified=datetime(2024, 1, 1, tzinfo=UTC),
        raw={
            "affected": [
                {
                    "package": {"ecosystem": "PyPI", "name": "django"},
                    "versions": [1, 2],
                }
            ]
        },
    )
    response = get("lookup-package", "django", "3.0.6")
    assert response.status_code == 500
    assert response.json() == {"detail": "a stored record could not be read"}


@pytest.mark.django_db
def test_an_unreadable_record_is_500_on_the_id_lookup_too() -> None:
    """Same rule for the ID endpoint."""
    Advisory.objects.create(
        osv_id="GHSA-broken",
        modified=datetime(2024, 1, 1, tzinfo=UTC),
        raw={"affected": ["not an object"]},
    )
    assert get("lookup-advisory", "GHSA-broken").status_code == 500


@pytest.mark.django_db
def test_the_package_endpoint_is_one_query(django_assert_num_queries: Any) -> None:
    """Query count stays flat however many records match."""
    for n in range(5):
        store(f"GHSA-{n}", [f"CVE-2020-{n}"])
    with django_assert_num_queries(1):
        response = get("lookup-package", "django", "3.0.6")
    assert len(response.json()["vulnerabilities"]) == 5


@pytest.mark.django_db
def test_the_browsable_api_renders_for_a_browser() -> None:
    """A browser gets an HTML page, which is the 'web page' for this task."""
    seed()
    response = get("lookup-advisory", "CVE-2020-1", accept="text/html")
    assert response.status_code == 200
    assert response["Content-Type"].startswith("text/html")


@pytest.mark.django_db
def test_the_api_is_read_only() -> None:
    """POST is refused with 405."""
    seed()
    response = APIClient().post(reverse("lookup-advisory", args=["CVE-2020-1"]))
    assert response.status_code == 405

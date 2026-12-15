from datetime import UTC, datetime
from typing import Any

import pytest

from advisories.exceptions import InvalidVersionError
from advisories.models import Advisory
from advisories.packages import pypi_vulnerabilities


def entry(name: str, ecosystem: str = "PyPI", **fields: Any) -> dict[str, Any]:
    """An `affected` entry for one package."""
    return {"package": {"ecosystem": ecosystem, "name": name}, **fields}


def span(introduced: str, fixed: str) -> list[dict[str, Any]]:
    """One ECOSYSTEM range from `introduced` up to, not including, `fixed`."""
    events = [{"introduced": introduced}, {"fixed": fixed}]
    return [{"type": "ECOSYSTEM", "events": events}]


def store(
    osv_id: str,
    affected: list[dict[str, Any]],
    aliases: list[str] | None = None,
    withdrawn: datetime | None = None,
) -> Advisory:
    """A stored record with the given affected entries and aliases."""
    raw = {"id": osv_id, "aliases": aliases or [], "affected": affected}
    return Advisory.objects.create(
        osv_id=osv_id,
        modified=datetime(2024, 1, 1, tzinfo=UTC),
        withdrawn=withdrawn,
        raw=raw,
    )


def django_035() -> list[dict[str, Any]]:
    """Django affected from 3.0 up to, not including, 3.0.7."""
    return [entry("django", ranges=span("3.0", "3.0.7"))]


@pytest.mark.django_db
def test_ghsa_and_pysec_share_a_cve_and_ghsa_is_primary() -> None:
    """One group per CVE, listing both records, with the GHSA chosen."""
    store("GHSA-aaaa", django_035(), ["CVE-2020-1", "PYSEC-2020-1"])
    store("PYSEC-2020-1", django_035(), ["CVE-2020-1", "GHSA-aaaa"])
    (group,) = pypi_vulnerabilities("django", "3.0.6")
    assert (group.key, group.display_id) == ("CVE-2020-1", "CVE-2020-1")
    assert group.primary.osv_id == "GHSA-aaaa"
    assert [r.osv_id for r in group.records] == ["GHSA-aaaa", "PYSEC-2020-1"]


@pytest.mark.django_db
def test_the_fixed_version_is_not_affected() -> None:
    """3.0.7 is the first safe release, so nothing comes back."""
    store("GHSA-aaaa", django_035(), ["CVE-2020-1"])
    assert pypi_vulnerabilities("django", "3.0.7") == ()


@pytest.mark.django_db
def test_withdrawn_records_are_excluded() -> None:
    """A withdrawn advisory is kept in the database but never reported."""
    store("GHSA-aaaa", django_035(), withdrawn=datetime(2024, 2, 1, tzinfo=UTC))
    assert pypi_vulnerabilities("django", "3.0.6") == ()


@pytest.mark.django_db
def test_other_packages_are_not_returned() -> None:
    """A record about flask says nothing about django."""
    store("GHSA-aaaa", [entry("flask", ranges=span("0", "9"))])
    assert pypi_vulnerabilities("django", "3.0.6") == ()


@pytest.mark.django_db
def test_another_ecosystems_entry_with_the_same_name_is_ignored() -> None:
    """A NuGet package that happens to be called django is not the PyPI one."""
    store("GHSA-aaaa", [entry("django", "NuGet", ranges=span("0", "9"))])
    assert pypi_vulnerabilities("django", "3.0.6") == ()


@pytest.mark.django_db
@pytest.mark.parametrize("spelling", ["Django", "DJANGO", "django"])
def test_the_requested_name_is_normalised(spelling: str) -> None:
    """Any spelling of the name finds the same record."""
    store("GHSA-aaaa", django_035())
    assert len(pypi_vulnerabilities(spelling, "3.0.6")) == 1


@pytest.mark.django_db
def test_a_multi_cve_record_appears_in_each_cves_group() -> None:
    """Separate CVEs stay separate groups, and the shared record sits in both."""
    store("GHSA-aaaa", django_035(), ["CVE-2020-1", "CVE-2020-2"])
    keys = [g.key for g in pypi_vulnerabilities("django", "3.0.6")]
    assert keys == ["CVE-2020-1", "CVE-2020-2"]


@pytest.mark.django_db
def test_a_malware_record_listing_exact_versions_is_primary() -> None:
    """MAL outranks the GHSA in the same group, and matches by listed version."""
    store("MAL-2022-1", [entry("evilpkg", versions=["1.0.0"])], ["CVE-2020-1"])
    store("GHSA-aaaa", [entry("evilpkg", ranges=span("0", "2"))], ["CVE-2020-1"])
    (group,) = pypi_vulnerabilities("evilpkg", "1.0.0")
    assert group.primary.osv_id == "MAL-2022-1"
    assert group.primary.matched[0].versions == ("1.0.0",)


@pytest.mark.django_db
def test_an_invalid_version_is_rejected_even_with_no_candidates() -> None:
    """Bad input is an error, not an empty answer that reads as 'safe'."""
    with pytest.raises(InvalidVersionError):
        pypi_vulnerabilities("nothing-stored", "latest")


@pytest.mark.django_db
def test_candidates_come_from_one_query(django_assert_num_queries: Any) -> None:
    """The cost doesn't grow with the number of records that match."""
    for n in range(5):
        store(f"GHSA-{n}", django_035(), [f"CVE-2020-{n}"])
    with django_assert_num_queries(1):
        assert len(pypi_vulnerabilities("django", "3.0.6")) == 5

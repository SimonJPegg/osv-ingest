from datetime import UTC, datetime
from typing import Any

import pytest

from advisories.exceptions import RecordNotFoundError
from advisories.models import Advisory
from advisories.records import lookup_groups, lookup_id


def store(
    osv_id: str,
    aliases: list[str],
    packages: tuple[str, ...] = ("django",),
    withdrawn: datetime | None = None,
    **raw_fields: Any,
) -> Advisory:
    """A stored record affecting the named PyPI packages."""
    affected = [
        {"package": {"ecosystem": "PyPI", "name": name, "purl": f"pkg:pypi/{name}"}}
        for name in packages
    ]
    raw = {"id": osv_id, "aliases": aliases, "affected": affected, **raw_fields}
    return Advisory.objects.create(
        osv_id=osv_id,
        modified=datetime(2024, 1, 1, tzinfo=UTC),
        withdrawn=withdrawn,
        raw=raw,
    )


@pytest.mark.django_db
def test_a_cve_returns_its_records_best_first_with_the_primary_named() -> None:
    """GHSA outranks PYSEC, so it leads the list and is the primary."""
    store("PYSEC-2020-1", ["CVE-2020-1"])
    store("GHSA-aaaa", ["CVE-2020-1"])
    result = lookup_id("CVE-2020-1")
    assert [r.osv_id for r in result.records] == ["GHSA-aaaa", "PYSEC-2020-1"]
    assert result.primary == "GHSA-aaaa"


@pytest.mark.django_db
def test_packages_are_distinct_across_records_and_sorted() -> None:
    """Two records naming django give one django, alongside the other packages."""
    store("GHSA-aaaa", ["CVE-2020-1"], packages=("django", "asgiref"))
    store("PYSEC-2020-1", ["CVE-2020-1"], packages=("django",))
    result = lookup_id("CVE-2020-1")
    assert [p.name for p in result.packages] == ["asgiref", "django"]
    assert result.packages[1].purl == "pkg:pypi/django"


@pytest.mark.django_db
def test_a_withdrawn_record_is_shown_but_never_primary() -> None:
    """The lookup explains what the ID was, but a withdrawn record can't win."""
    gone = datetime(2024, 2, 1, tzinfo=UTC)
    store("GHSA-aaaa", ["CVE-2020-1"], withdrawn=gone)
    store("PYSEC-2020-1", ["CVE-2020-1"])
    result = lookup_id("CVE-2020-1")
    assert result.primary == "PYSEC-2020-1"
    assert result.records[0].withdrawn == gone


@pytest.mark.django_db
def test_withdrawn_records_do_not_contribute_packages() -> None:
    """A package named only by a withdrawn record isn't reported as affected."""
    gone = datetime(2024, 2, 1, tzinfo=UTC)
    store("GHSA-aaaa", ["CVE-2020-1"], packages=("oldpkg",), withdrawn=gone)
    assert lookup_id("CVE-2020-1").packages == ()


@pytest.mark.django_db
def test_when_every_record_is_withdrawn_there_is_no_primary() -> None:
    """Nothing live to name, so the primary is None."""
    store("GHSA-aaaa", ["CVE-2020-1"], withdrawn=datetime(2024, 2, 1, tzinfo=UTC))
    assert lookup_id("CVE-2020-1").primary is None


@pytest.mark.django_db
def test_a_records_own_id_works_as_the_key() -> None:
    """Asking by GHSA ID returns that record and anything listing it."""
    store("GHSA-aaaa", ["PYSEC-2020-1"])
    store("PYSEC-2020-1", ["GHSA-aaaa"])
    assert len(lookup_id("GHSA-aaaa").records) == 2


@pytest.mark.django_db
def test_severity_and_references_come_with_each_record() -> None:
    """The detail is read from the stored JSON."""
    store(
        "GHSA-aaaa",
        ["CVE-2020-1"],
        database_specific={"severity": "HIGH"},
        references=[{"type": "FIX", "url": "https://example.test/fix"}],
    )
    (record,) = lookup_id("CVE-2020-1").records
    assert record.severity.label == "HIGH"
    assert record.references[0].url == "https://example.test/fix"


@pytest.mark.django_db
def test_an_unknown_id_is_a_specific_error() -> None:
    """Not found is an exception the API maps to 404, not an empty result."""
    with pytest.raises(RecordNotFoundError):
        lookup_id("CVE-0000-0")


@pytest.mark.django_db
def test_the_lookup_is_one_query(django_assert_num_queries: Any) -> None:
    """The cost doesn't grow with the number of records."""
    for n in range(4):
        store(f"GHSA-{n}", ["CVE-2020-1"])
    with django_assert_num_queries(1):
        assert len(lookup_id("CVE-2020-1").records) == 4


@pytest.mark.django_db
def test_groups_for_an_id_pick_the_best_live_record() -> None:
    """No version is involved: the primary is the lowest rank among live records."""
    store("PYSEC-2020-1", ["CVE-2020-1"])
    store("GHSA-aaaa", ["CVE-2020-1"])

    (group,) = lookup_groups("CVE-2020-1")

    assert (group.display_id, group.primary.osv_id) == ("CVE-2020-1", "GHSA-aaaa")
    assert group.primary.matched == ()


@pytest.mark.django_db
def test_groups_ignore_withdrawn_records() -> None:
    """A withdrawn record can't be primary, and can't even be a member."""
    store("GHSA-aaaa", ["CVE-2020-1"], withdrawn=datetime(2024, 2, 1, tzinfo=UTC))
    store("PYSEC-2020-1", ["CVE-2020-1"])

    (group,) = lookup_groups("CVE-2020-1")

    assert [r.osv_id for r in group.records] == ["PYSEC-2020-1"]


@pytest.mark.django_db
def test_groups_are_empty_when_every_record_is_withdrawn() -> None:
    """Known but dead: nothing to enforce, which is different from unknown."""
    store("GHSA-aaaa", [], withdrawn=datetime(2024, 2, 1, tzinfo=UTC))

    assert lookup_groups("GHSA-aaaa") == ()


@pytest.mark.django_db
def test_groups_for_an_unknown_id_is_a_specific_error() -> None:
    with pytest.raises(RecordNotFoundError):
        lookup_groups("CVE-0000-0")

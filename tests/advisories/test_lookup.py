from datetime import UTC, datetime

import pytest

from advisories.lookup import records_with_key
from advisories.models import Advisory


def make_advisory(osv_id: str, **fields: list[str]) -> Advisory:
    """A stored record whose raw JSON carries the given alias-like fields."""
    return Advisory.objects.create(
        osv_id=osv_id,
        modified=datetime(2024, 1, 1, tzinfo=UTC),
        raw={"id": osv_id, **fields},
    )


def ids(key: str) -> list[str]:
    """The matching OSV IDs, in the order the lookup returns them."""
    return [advisory.osv_id for advisory in records_with_key(key)]


@pytest.mark.django_db
def test_a_shared_cve_returns_every_record_naming_it() -> None:
    """The GHSA and the PYSEC record both list the CVE, so both come back."""
    make_advisory("GHSA-aaaa", aliases=["CVE-2020-1", "PYSEC-2020-1"])
    make_advisory("PYSEC-2020-1", aliases=["CVE-2020-1", "GHSA-aaaa"])
    make_advisory("GHSA-other", aliases=["CVE-2020-2"])
    assert ids("CVE-2020-1") == ["GHSA-aaaa", "PYSEC-2020-1"]


@pytest.mark.django_db
def test_a_record_is_found_by_its_own_id() -> None:
    """A record with no aliases still answers to its own ID."""
    make_advisory("GHSA-lonely")
    assert ids("GHSA-lonely") == ["GHSA-lonely"]


@pytest.mark.django_db
def test_an_alias_finds_the_record_that_lists_it_and_the_record_it_names() -> None:
    """Asking by the PYSEC ID returns itself and the GHSA that lists it."""
    make_advisory("GHSA-aaaa", aliases=["PYSEC-2020-1"])
    make_advisory("PYSEC-2020-1")
    assert ids("PYSEC-2020-1") == ["GHSA-aaaa", "PYSEC-2020-1"]


@pytest.mark.django_db
def test_upstream_ids_are_keys() -> None:
    """A distro record's upstream CVE groups it with that CVE."""
    make_advisory("DEBIAN-CVE-2021-1", upstream=["CVE-2021-1"])
    assert ids("CVE-2021-1") == ["DEBIAN-CVE-2021-1"]


@pytest.mark.django_db
def test_related_ids_are_not_keys() -> None:
    """Related is a link only, so it never groups records."""
    make_advisory("GHSA-aaaa", related=["CVE-2020-9"])
    assert ids("CVE-2020-9") == []


@pytest.mark.django_db
def test_the_match_is_one_level_deep() -> None:
    """A shares nothing with C directly, so asking for C does not return A."""
    make_advisory("A-1", aliases=["B-1"])
    make_advisory("B-1", aliases=["C-1"])
    assert ids("C-1") == ["B-1"]


@pytest.mark.django_db
def test_an_unknown_key_matches_nothing() -> None:
    """No match is an empty result, not an error: the caller decides what that means."""
    make_advisory("GHSA-aaaa", aliases=["CVE-2020-1"])
    assert ids("CVE-0000-0") == []


@pytest.mark.django_db
def test_a_partial_id_does_not_match() -> None:
    """Containment is exact, so a prefix of an alias finds nothing."""
    make_advisory("GHSA-aaaa", aliases=["CVE-2020-12"])
    assert ids("CVE-2020-1") == []

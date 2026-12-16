from datetime import UTC, datetime
from typing import Any

import pytest

from advisories.catalog import vulnerability_catalog
from advisories.models import Advisory


def store(
    osv_id: str,
    aliases: list[str],
    names: tuple[str, ...] = ("django",),
    withdrawn: datetime | None = None,
    affected: list[Any] | None = None,
) -> Advisory:
    """A stored record naming the given PyPI packages."""
    entries = affected or [
        {"package": {"ecosystem": "PyPI", "name": name}} for name in names
    ]
    raw = {"id": osv_id, "aliases": aliases, "affected": entries}
    return Advisory.objects.create(
        osv_id=osv_id,
        modified=datetime(2024, 1, 1, tzinfo=UTC),
        withdrawn=withdrawn,
        raw=raw,
    )


@pytest.mark.django_db
def test_records_sharing_a_cve_are_one_entry_with_both_records_packages() -> None:
    store("GHSA-aaaa", ["CVE-1"], names=("django",))
    store("PYSEC-1", ["CVE-1"], names=("django", "Flask"))

    (entry,) = vulnerability_catalog()

    assert entry.group.display_id == "CVE-1"
    assert entry.group.primary.osv_id == "GHSA-aaaa"
    assert entry.packages == ("django", "flask")


@pytest.mark.django_db
def test_withdrawn_records_are_left_out() -> None:
    store("GHSA-aaaa", ["CVE-1"], withdrawn=datetime(2024, 2, 1, tzinfo=UTC))
    store("GHSA-bbbb", [], names=("flask",))

    entries = vulnerability_catalog()

    assert [e.group.display_id for e in entries] == ["GHSA-bbbb"]


@pytest.mark.django_db
def test_entries_come_in_group_key_order() -> None:
    store("GHSA-zzzz", [])
    store("GHSA-aaaa", [])

    assert [e.group.key for e in vulnerability_catalog()] == ["GHSA-aaaa", "GHSA-zzzz"]


@pytest.mark.django_db
def test_a_record_we_cannot_read_still_appears_without_packages() -> None:
    store("GHSA-bad", [], affected=["not an object"])

    (entry,) = vulnerability_catalog()

    assert (entry.group.display_id, entry.packages) == ("GHSA-bad", ())


@pytest.mark.django_db
def test_other_ecosystems_are_not_listed_as_pypi_packages() -> None:
    store(
        "GHSA-aaaa",
        [],
        affected=[{"package": {"ecosystem": "npm", "name": "left-pad"}}],
    )

    (entry,) = vulnerability_catalog()

    assert entry.packages == ()

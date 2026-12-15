import json
from pathlib import Path
from typing import Any

import pytest

from advisories.affected import (
    AffectedPackage,
    AffectedRange,
    RangeEvent,
    affected_packages,
    normalise_name,
)
from advisories.exceptions import MalformedAffectedError


def fixture(osv_id: str) -> dict[str, Any]:
    """A real OSV record saved from the PyPI feed."""
    path = Path(__file__).parents[1] / "fixtures" / "osv" / f"{osv_id}.json"
    return json.loads(path.read_text())


def entry(name: str = "django", ecosystem: str = "PyPI", **fields: Any) -> dict:
    """An `affected` entry with just the parts a test cares about."""
    return {"package": {"ecosystem": ecosystem, "name": name}, **fields}


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("Django", "django"),
        ("django", "django"),
        ("typing_extensions", "typing-extensions"),
        ("Zope.Interface", "zope-interface"),
        ("a--b__c..d", "a-b-c-d"),
    ],
)
def test_normalise_name_follows_pep_503(name: str, expected: str) -> None:
    """Spelling variants of one package compare equal."""
    assert normalise_name(name) == expected


def test_the_django_record_keeps_both_entries_with_their_ranges_in_order() -> None:
    """Two entries for one package stay separate, and event order is preserved."""
    packages = affected_packages(fixture("GHSA-2m34-jcjv-45xf"), "PyPI")
    assert [package.name for package in packages] == ["django", "django"]
    events = [[(e.kind, e.value) for e in p.ranges[0].events] for p in packages]
    assert events == [
        [("introduced", "2.2a1"), ("fixed", "2.2.13")],
        [("introduced", "3.0a1"), ("fixed", "3.0.7")],
    ]
    assert packages[0].purl == "pkg:pypi/django"
    assert len(packages[0].versions) == 16


def test_a_versions_only_malware_record_has_no_ranges() -> None:
    """MAL records list exact versions and no ranges."""
    (package,) = affected_packages(fixture("MAL-2026-21795"), "PyPI")
    assert package.name == "argus-fim"
    assert package.ranges == ()
    assert len(package.versions) == 3


def test_a_record_with_neither_versions_nor_ranges_still_names_the_package() -> None:
    """The entry is kept: whether it matches anything is the matcher's job."""
    (package,) = affected_packages(fixture("PYSEC-2022-15"), "PyPI")
    assert (package.name, package.versions, package.ranges) == ("loguru", (), ())


def test_other_ecosystems_in_the_same_record_drop_out() -> None:
    """A PyPI lookup never sees the NuGet entry that shares its record."""
    raw = {"affected": [entry("Newtonsoft.Json", "NuGet"), entry("django")]}
    assert [p.name for p in affected_packages(raw, "PyPI")] == ["django"]


def test_the_ecosystem_suffix_is_ignored() -> None:
    """Debian:12 counts as Debian, so one job covers every release."""
    raw = {"affected": [entry("openssl", "Debian:12"), entry("openssl", "Debian:11")]}
    assert len(affected_packages(raw, "Debian")) == 2


def test_names_are_normalised_on_the_way_out() -> None:
    """Matching compares normalised names, so the stored spelling doesn't matter."""
    (package,) = affected_packages({"affected": [entry("Typing_Extensions")]}, "PyPI")
    assert package.name == "typing-extensions"


@pytest.mark.parametrize(
    "events",
    [
        [{"introduced": "0"}, {"last_affected": "1.2"}],
        [{"introduced": "1.0"}, {"limit": "2.0"}],
        [
            {"introduced": "0"},
            {"fixed": "1.0"},
            {"introduced": "2.0"},
            {"fixed": "2.1"},
        ],
    ],
)
def test_every_event_kind_survives_in_order(events: list[dict[str, str]]) -> None:
    """introduced, fixed, last_affected and limit all come through as kind and value."""
    raw = {"affected": [entry(ranges=[{"type": "ECOSYSTEM", "events": events}])]}
    (package,) = affected_packages(raw, "PyPI")
    kinds = [(e.kind, e.value) for e in package.ranges[0].events]
    assert kinds == [(k, v) for event in events for k, v in event.items()]


def test_git_ranges_are_kept_and_labelled() -> None:
    """The type is preserved, so the matcher can decide a GIT range can't match."""
    ranges = [{"type": "GIT", "repo": "https://x", "events": [{"introduced": "0"}]}]
    (package,) = affected_packages({"affected": [entry(ranges=ranges)]}, "PyPI")
    assert package.ranges == (
        AffectedRange(type="GIT", events=(RangeEvent(kind="introduced", value="0"),)),
    )


def test_unreadable_events_are_dropped() -> None:
    """An event with no known kind or a non-string value carries nothing we can use."""
    events = [{"introduced": "0"}, {"mystery": "1"}, {"fixed": 2}]
    raw = {"affected": [entry(ranges=[{"type": "ECOSYSTEM", "events": events}])]}
    (package,) = affected_packages(raw, "PyPI")
    assert [e.kind for e in package.ranges[0].events] == ["introduced"]


@pytest.mark.parametrize("raw", [{}, {"affected": []}, {"id": "X"}])
def test_a_record_with_nothing_affected_gives_an_empty_tuple(raw: dict) -> None:
    """No affected data is a normal state, not an error."""
    assert affected_packages(raw, "PyPI") == ()


def test_an_entry_without_a_package_name_is_skipped() -> None:
    """Entries with no usable name can't be matched by name."""
    raw = {"affected": [{"package": {"ecosystem": "PyPI"}}, {"versions": ["1"]}]}
    assert affected_packages(raw, "PyPI") == ()


@pytest.mark.parametrize(
    "raw",
    [
        {"affected": ["not an object"]},
        {"affected": [entry(versions=[1, 2])]},
        {"affected": [entry(ranges=["nope"])]},
        {"affected": [entry(ranges=[{"type": "ECOSYSTEM", "events": [5]}])]},
    ],
)
def test_malformed_entries_raise_one_specific_error(raw: dict) -> None:
    """Wrong shapes raise MalformedAffectedError rather than a bare AttributeError."""
    with pytest.raises(MalformedAffectedError):
        affected_packages(raw, "PyPI")


def test_models_are_frozen_and_hashable() -> None:
    """Immutable, so results can be compared and put in sets."""
    package = AffectedPackage(
        ecosystem="PyPI", name="x", purl=None, versions=("1",), ranges=()
    )
    assert package in {package}

import json
from pathlib import Path
from typing import Any

import pytest

from advisories.affected import (
    AffectedPackage,
    AffectedRange,
    RangeEvent,
    affected_packages,
)
from advisories.exceptions import InvalidVersionError
from advisories.matching import matching_entries, package_affected, parse_version


def fixture(osv_id: str) -> dict[str, Any]:
    """A real OSV record saved from the PyPI feed."""
    path = Path(__file__).parents[1] / "fixtures" / "osv" / f"{osv_id}.json"
    return json.loads(path.read_text())


def introduced(value: str) -> RangeEvent:
    """An `introduced` event."""
    return RangeEvent(kind="introduced", value=value)


def fixed(value: str) -> RangeEvent:
    """A `fixed` event."""
    return RangeEvent(kind="fixed", value=value)


def last_affected(value: str) -> RangeEvent:
    """A `last_affected` event."""
    return RangeEvent(kind="last_affected", value=value)


def limit(value: str) -> RangeEvent:
    """A `limit` event."""
    return RangeEvent(kind="limit", value=value)


def ranged(*events: RangeEvent, kind: str = "ECOSYSTEM") -> AffectedPackage:
    """A package whose only data is one range made of the given events."""
    return AffectedPackage(
        ecosystem="PyPI",
        name="django",
        purl=None,
        versions=(),
        ranges=(AffectedRange(type=kind, events=events),),
    )


def listed(*versions: str) -> AffectedPackage:
    """A package that only lists exact versions."""
    return AffectedPackage(
        ecosystem="PyPI", name="django", purl=None, versions=versions, ranges=()
    )


def hits(package: AffectedPackage, version: str) -> bool:
    """Whether the package covers the version, parsed the way the API will."""
    return package_affected(package, parse_version(version))


@pytest.mark.parametrize(
    ("version", "expected"),
    [
        ("2.2a1", True),
        ("2.2rc1", True),
        ("2.2.12", True),
        ("2.2.13", False),
        ("2.2a0", False),
        ("2.1.9", False),
        ("3.0", False),
    ],
)
def test_introduced_then_fixed_is_inclusive_then_exclusive(
    version: str, expected: bool
) -> None:
    """introduced is the first affected version, fixed is the first safe one."""
    package = ranged(introduced("2.2a1"), fixed("2.2.13"))
    assert hits(package, version) is expected


@pytest.mark.parametrize(
    ("version", "expected"), [("1.0", True), ("1.2", True), ("1.2.1", False)]
)
def test_last_affected_is_inclusive(version: str, expected: bool) -> None:
    """last_affected is itself affected, unlike fixed."""
    package = ranged(introduced("1.0"), last_affected("1.2"))
    assert hits(package, version) is expected


@pytest.mark.parametrize(
    ("version", "expected"), [("0.1", True), ("1.9", True), ("2.0", False)]
)
def test_limit_is_an_exclusive_upper_bound(version: str, expected: bool) -> None:
    """limit ends the range the way fixed does."""
    package = ranged(introduced("0"), limit("2.0"))
    assert hits(package, version) is expected


@pytest.mark.parametrize(
    ("version", "expected"),
    [("0.5", True), ("1.0", False), ("1.5", False), ("2.0", True), ("2.1", False)],
)
def test_two_spans_in_one_range(version: str, expected: bool) -> None:
    """A range can be affected, fixed, affected again, then fixed again."""
    package = ranged(
        introduced("0"),
        fixed("1.0"),
        introduced("2.0"),
        fixed("2.1"),
    )
    assert hits(package, version) is expected


def test_event_order_in_the_record_does_not_matter() -> None:
    """Events are sorted by version, so a shuffled record gives the same answer."""
    shuffled = ranged(fixed("1.0"), introduced("0"))
    assert hits(shuffled, "0.5") is True
    assert hits(shuffled, "1.0") is False


def test_introduced_equal_to_fixed_is_an_empty_range() -> None:
    """The PYSEC-2024-258 shape: nothing is affected, not everything."""
    package = ranged(introduced("1.0"), fixed("1.0"))
    assert [hits(package, v) for v in ("0.9", "1.0", "1.1")] == [False] * 3


def test_a_range_with_no_end_runs_forever() -> None:
    """introduced with no fixed means every later version is affected."""
    package = ranged(introduced("1.0"))
    assert hits(package, "0.9") is False
    assert hits(package, "99.0") is True


def test_zero_means_everything_before_the_fix() -> None:
    """introduced 0 is the lowest possible version, epochs and pre-releases included."""
    package = ranged(introduced("0"), fixed("1.0"))
    assert hits(package, "0.0.1.dev1") is True


@pytest.mark.parametrize(
    ("version", "expected"),
    [("1.0", True), ("1.0.0", True), ("1.0.post1", False), ("1.0rc1", False)],
)
def test_listed_versions_compare_as_pep_440(version: str, expected: bool) -> None:
    """1.0 and 1.0.0 are the same release, and a post or pre release is another."""
    assert hits(listed("1.0"), version) is expected


def test_unreadable_listed_versions_are_skipped_not_fatal() -> None:
    """The feed has versions like 0.9-doduo, which no PEP 440 input can equal."""
    package = listed("0.9-doduo", "1.0")
    assert hits(package, "1.0") is True
    assert hits(package, "0.9") is False


def test_git_ranges_never_match() -> None:
    """A commit-hash range can't say anything about a PyPI version."""
    package = ranged(introduced("0"), kind="GIT")
    assert hits(package, "1.0") is False


def test_a_range_with_an_unreadable_event_never_matches() -> None:
    """Chosen behaviour: a range we can't evaluate is skipped (a documented gap)."""
    package = ranged(introduced("0"), fixed("7.2.0-12.1"))
    assert hits(package, "1.0") is False


def test_the_django_record_matches_by_series() -> None:
    """Real data: 3.0.6 is in the 3.0 span, 3.0.7 is the fix, 3.1 isn't mentioned."""
    packages = affected_packages(fixture("GHSA-2m34-jcjv-45xf"), "PyPI")
    expected = {"2.2.12": 1, "2.2.13": 0, "3.0.6": 1, "3.0.7": 0, "3.1": 0}
    found = {v: len(matching_entries(packages, "django", v)) for v in expected}
    assert found == expected


def test_matching_uses_the_normalised_name() -> None:
    """Django, DJANGO and django ask about the same package."""
    packages = affected_packages(fixture("GHSA-2m34-jcjv-45xf"), "PyPI")
    assert len(matching_entries(packages, "Django", "3.0.6")) == 1
    assert matching_entries(packages, "flask", "3.0.6") == ()


def test_a_versions_only_malware_record_matches_its_listed_versions() -> None:
    """MAL records have no ranges: the listed releases match and others don't."""
    packages = affected_packages(fixture("MAL-2026-21795"), "PyPI")
    assert len(matching_entries(packages, "argus-fim", "1.2.0")) == 1
    assert matching_entries(packages, "argus-fim", "1.4.0") == ()


def test_a_record_with_no_versions_or_ranges_matches_nothing() -> None:
    """PYSEC-2022-15 names loguru but gives nothing to compare against."""
    packages = affected_packages(fixture("PYSEC-2022-15"), "PyPI")
    assert matching_entries(packages, "loguru", "0.6.0") == ()


@pytest.mark.parametrize("text", ["", "latest", "1.0-bulbasaur", "not a version"])
def test_an_invalid_requested_version_is_a_specific_error(text: str) -> None:
    """Bad input is the caller's mistake, so the API can answer 400."""
    with pytest.raises(InvalidVersionError):
        matching_entries([], "django", text)


@pytest.mark.parametrize(
    ("version", "expected"),
    [
        ("0.5", True),
        ("99.0", True),
        ("1!0.5", True),
        ("1!1.0", False),
        ("2!0.1", False),
    ],
)
def test_epochs_order_above_every_epochless_version(
    version: str, expected: bool
) -> None:
    """1!1.0 is newer than 99.0, so a fix at 1!1.0 leaves all of epoch 0 affected."""
    package = ranged(introduced("0"), fixed("1!1.0"))
    assert hits(package, version) is expected


@pytest.mark.parametrize(
    ("version", "expected"),
    [
        ("0.5", True),
        ("1.0", True),
        ("1.0.post1", False),
        ("1.5", False),
        ("2.0", False),
    ],
)
def test_last_affected_and_limit_together_end_at_the_earlier_bound(
    version: str, expected: bool
) -> None:
    """The first bound reached ends the span, so the later limit changes nothing."""
    package = ranged(introduced("0"), last_affected("1.0"), limit("2.0"))
    assert hits(package, version) is expected


@pytest.mark.parametrize(
    "events",
    [
        [introduced("1.0"), fixed("1.0a1")],
        [introduced("1.0.post1"), fixed("1.0")],
    ],
)
def test_a_fix_older_than_its_introduction_leaves_the_range_open(
    events: list[RangeEvent],
) -> None:
    """Malformed order: sorted by version the fix comes first and ends nothing.

    Every version from the introduction upward is reported. That errs towards
    flagging a package, not towards calling it clear.
    """
    package = ranged(*events)
    assert hits(package, "0.5") is False
    assert hits(package, "99.0") is True


def test_a_hit_keeps_only_the_range_that_matched() -> None:
    """Two ranges, one hit: the other is dropped so the policy input stays small."""
    package = AffectedPackage(
        ecosystem="PyPI",
        name="django",
        purl=None,
        versions=(),
        ranges=(
            AffectedRange(type="ECOSYSTEM", events=(introduced("1.0"), fixed("1.5"))),
            AffectedRange(type="ECOSYSTEM", events=(introduced("3.0"), fixed("3.1"))),
        ),
    )

    (hit,) = matching_entries([package], "django", "3.0.6")

    assert [r.events for r in hit.ranges] == [(introduced("3.0"), fixed("3.1"))]


def test_a_hit_keeps_only_the_listed_version_that_matched() -> None:
    """The 1.48 million listed versions in the feed are mostly noise for one lookup."""
    (hit,) = matching_entries([listed("1.0", "1.1", "1.2")], "django", "1.1")

    assert hit.versions == ("1.1",)


def test_a_range_hit_drops_the_listed_versions() -> None:
    """A listed version is only kept when it was the reason for the match."""
    package = AffectedPackage(
        ecosystem="PyPI",
        name="django",
        purl=None,
        versions=("1.0", "2.0"),
        ranges=(AffectedRange(type="ECOSYSTEM", events=(introduced("3.0"),)),),
    )

    (hit,) = matching_entries([package], "django", "3.5")

    assert hit.versions == ()
    assert len(hit.ranges) == 1

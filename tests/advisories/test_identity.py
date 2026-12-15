import pytest

from advisories.identity import group_keys, priority_rank, source_prefix


@pytest.mark.parametrize(
    ("osv_id", "prefix"),
    [
        ("GHSA-2m34-jcjv-45xf", "GHSA"),
        ("PYSEC-2020-32", "PYSEC"),
        ("MAL-2022-1234", "MAL"),
        ("OSV-2020-1", "OSV"),
        ("CVE-2020-13596", "CVE"),
        ("DEBIAN-CVE-2021-44228", "DEBIAN-CVE"),
        ("DSA-5000-1", "DSA"),
        ("DTLA-1-1", "DTLA"),
        ("DTSA-1-1", "DTSA"),
        ("GRADLE-2021-1", "GRADLE"),
        ("DEMO-SCHEMA-1", "DEMO"),
        ("DEBIAN-FOO-1", "DEBIAN"),
        ("GHSAX-1", "GHSAX"),
        ("garbage", "garbage"),
        ("", ""),
    ],
)
def test_source_prefix(osv_id: str, prefix: str) -> None:
    """The prefix is the longest known source, else the first dash segment."""
    assert source_prefix(osv_id) == prefix


@pytest.mark.parametrize(
    ("prefix", "rank"),
    [
        ("MAL", 1),
        ("GHSA", 2),
        ("PYSEC", 3),
        ("GO", 3),
        ("OSV", 4),
        ("DEBIAN-CVE", 5),
        ("CVE", 6),
        ("DSA", 7),
        ("DTLA", 7),
        ("GSD", 8),
        ("GRADLE", 9),
        ("DTSA", 9),
        ("garbage", 9),
    ],
)
def test_priority_rank(prefix: str, rank: int) -> None:
    """Lowest wins; ties are deliberate; unknown sources rank below every known one."""
    assert priority_rank(prefix) == rank


def test_group_keys_for_single_cve_record() -> None:
    """A GHSA naming one CVE groups under its own ID and that CVE."""
    keys = group_keys("GHSA-aaaa", ["CVE-2020-1"], [])
    assert keys == ("CVE-2020-1", "GHSA-aaaa")


def test_group_keys_for_seven_cve_record() -> None:
    """Every alias is a key, so the record is reachable from each CVE."""
    cves = [f"CVE-2020-{n}" for n in range(7)]
    assert group_keys("GHSA-bbbb", cves, []) == (*cves, "GHSA-bbbb")


def test_group_keys_for_ghsa_only_record() -> None:
    """No aliases: the record is in a group of its own ID."""
    assert group_keys("GHSA-cccc", [], []) == ("GHSA-cccc",)


def test_group_keys_include_upstream_but_not_related() -> None:
    """Upstream joins the group (Debian's link to the CVE); related is only a link."""
    keys = group_keys("DEBIAN-CVE-2021-1", [], ["CVE-2021-1"])
    assert keys == ("CVE-2021-1", "DEBIAN-CVE-2021-1")


def test_group_keys_are_deduplicated_sorted_and_skip_blanks() -> None:
    """Stable output: an alias equal to the own ID, repeats and blanks add nothing."""
    keys = group_keys("B-1", ["B-1", "A-1", "A-1", ""], ["A-1"])
    assert keys == ("A-1", "B-1")

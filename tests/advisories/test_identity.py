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


def test_a_record_with_one_cve_joins_that_cves_group() -> None:
    """The GHSA is in the CVE's group, not a group of its own ID."""
    assert group_keys("GHSA-aaaa", ["CVE-2020-1"], []) == ("CVE-2020-1",)


def test_a_multi_cve_record_joins_each_cves_group() -> None:
    """Seven CVEs means seven groups, which are not merged into one."""
    cves = [f"CVE-2020-{n}" for n in range(7)]
    assert group_keys("GHSA-bbbb", cves, []) == tuple(cves)


def test_without_a_cve_the_ghsa_is_the_group() -> None:
    """A PYSEC record that only knows the GHSA lands in the GHSA's group."""
    assert group_keys("PYSEC-1", ["GHSA-cccc"], []) == ("GHSA-cccc",)


def test_a_ghsa_with_no_aliases_is_its_own_group() -> None:
    """No CVE and no other GHSA: the record's own ID."""
    assert group_keys("GHSA-cccc", [], []) == ("GHSA-cccc",)


def test_a_record_with_nothing_to_join_is_its_own_group() -> None:
    """A MAL record with no aliases groups by its own ID."""
    assert group_keys("MAL-2022-1", [], []) == ("MAL-2022-1",)


def test_upstream_cves_count_but_related_ones_do_not() -> None:
    """Debian's upstream CVE is the group. Related is only a link, so it's not here."""
    assert group_keys("DEBIAN-CVE-2021-1", [], ["CVE-2021-1"]) == ("CVE-2021-1",)


def test_groups_are_deduplicated_sorted_and_skip_blanks() -> None:
    """Stable output: repeats and blanks add nothing, and order is alphabetical."""
    keys = group_keys("GHSA-x", ["CVE-2-2", "CVE-1-1", "CVE-1-1", ""], ["CVE-2-2"])
    assert keys == ("CVE-1-1", "CVE-2-2")

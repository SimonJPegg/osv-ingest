from datetime import UTC, datetime

from advisories.details import Severity
from advisories.identity import group_keys, priority_rank, source_prefix
from advisories.selection import Finding, group_findings


def finding(osv_id: str, aliases: list[str] | None = None) -> Finding:
    """A finding built the way the real code builds it, from an ID and its aliases."""
    prefix = source_prefix(osv_id)
    return Finding(
        osv_id=osv_id,
        prefix=prefix,
        rank=priority_rank(prefix),
        groups=group_keys(osv_id, aliases or [], []),
        modified=datetime(2024, 1, 1, tzinfo=UTC),
        summary="",
        severity=Severity(label=None, vectors=()),
        references=(),
        matched=(),
    )


def test_no_findings_means_no_groups() -> None:
    """Nothing applies, so there is nothing to explain."""
    assert group_findings([]) == ()


def test_ghsa_outranks_pysec_when_they_share_a_cve() -> None:
    """The CVE's group lists both, and the GHSA is primary."""
    ghsa = finding("GHSA-aaaa", ["CVE-2020-1", "PYSEC-2020-1"])
    pysec = finding("PYSEC-2020-1", ["CVE-2020-1", "GHSA-aaaa"])
    (group,) = group_findings([pysec, ghsa])
    assert group.key == "CVE-2020-1"
    assert group.primary.osv_id == "GHSA-aaaa"
    assert [r.osv_id for r in group.records] == ["GHSA-aaaa", "PYSEC-2020-1"]


def test_the_cve_is_the_displayed_id_when_the_group_has_one() -> None:
    """Cloudsmith shows the CVE, even though the primary record is the GHSA."""
    (group,) = group_findings([finding("GHSA-aaaa", ["CVE-2020-1"])])
    assert group.display_id == "CVE-2020-1"


def test_without_a_cve_the_display_id_is_the_primary_record() -> None:
    """A GHSA-only group falls back to the primary record's own ID."""
    (group,) = group_findings([finding("GHSA-aaaa")])
    assert (group.key, group.display_id) == ("GHSA-aaaa", "GHSA-aaaa")


def test_malware_outranks_everything() -> None:
    """MAL is rank 1, so it is primary even over a GHSA in the same group."""
    mal = finding("MAL-2022-1", ["CVE-2020-1"])
    ghsa = finding("GHSA-aaaa", ["CVE-2020-1"])
    (group,) = group_findings([ghsa, mal])
    assert group.primary.osv_id == "MAL-2022-1"


def test_equal_ranks_go_to_the_lowest_id() -> None:
    """GO and PYSEC share a rank, so the alphabetically lowest ID wins."""
    later = finding("PYSEC-2020-9", ["CVE-2020-1"])
    earlier = finding("GO-2020-1", ["CVE-2020-1"])
    (group,) = group_findings([later, earlier])
    assert group.primary.osv_id == "GO-2020-1"


def test_a_multi_cve_record_appears_in_each_cves_group() -> None:
    """Separate CVEs stay separate groups, and the shared record sits in both."""
    shared = finding("GHSA-aaaa", ["CVE-2020-1", "CVE-2020-2"])
    only_second = finding("PYSEC-2020-2", ["CVE-2020-2"])
    first, second = group_findings([shared, only_second])
    assert (first.key, [r.osv_id for r in first.records]) == (
        "CVE-2020-1",
        ["GHSA-aaaa"],
    )
    assert second.key == "CVE-2020-2"
    assert [r.osv_id for r in second.records] == ["GHSA-aaaa", "PYSEC-2020-2"]


def test_unknown_sources_rank_last_but_still_group() -> None:
    """A source we don't rank never beats a known one."""
    unknown = finding("GRADLE-2020-1", ["CVE-2020-1"])
    pysec = finding("PYSEC-2020-1", ["CVE-2020-1"])
    (group,) = group_findings([unknown, pysec])
    assert group.primary.osv_id == "PYSEC-2020-1"
    assert group.records[-1].osv_id == "GRADLE-2020-1"


def test_groups_come_back_in_key_order() -> None:
    """Stable output, so a response doesn't reshuffle between calls."""
    findings = [finding("MAL-2022-1"), finding("GHSA-aaaa", ["CVE-2020-1"])]
    assert [g.key for g in group_findings(findings)] == ["CVE-2020-1", "MAL-2022-1"]

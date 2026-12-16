from collections import defaultdict
from collections.abc import Iterable

from pydantic import AwareDatetime, BaseModel, ConfigDict

from advisories.affected import AffectedPackage
from advisories.details import Reference, Severity
from advisories.identity import source_prefix


class Finding(BaseModel):
    """A record that applies to a package version, with what matched and its rank."""

    model_config = ConfigDict(frozen=True)

    osv_id: str
    prefix: str
    rank: int
    groups: tuple[str, ...]
    modified: AwareDatetime
    summary: str
    severity: Severity
    references: tuple[Reference, ...]
    matched: tuple[AffectedPackage, ...]


class VulnerabilityGroup(BaseModel):
    """Records describing one vulnerability, with the most authoritative one chosen."""

    model_config = ConfigDict(frozen=True)

    key: str
    # Show the CVE when the group has one, else the primary record's ID (given rule).
    display_id: str
    primary: Finding
    records: tuple[Finding, ...]


def _authority(finding: Finding) -> tuple[int, str]:
    """Sort key: lowest rank wins, then the alphabetically lowest ID."""
    return (finding.rank, finding.osv_id)


def _group(key: str, findings: Iterable[Finding]) -> VulnerabilityGroup:
    """One group from its members, best record first."""
    records = tuple(sorted(findings, key=_authority))
    primary = records[0]
    is_cve = source_prefix(key) == "CVE"
    return VulnerabilityGroup(
        key=key,
        display_id=key if is_cve else primary.osv_id,
        primary=primary,
        records=records,
    )


def group_findings(findings: Iterable[Finding]) -> tuple[VulnerabilityGroup, ...]:
    """Put each finding in every group it joins, and pick each group's primary."""
    members: dict[str, list[Finding]] = defaultdict(list)
    for finding in findings:
        for key in finding.groups:
            members[key].append(finding)
    return tuple(_group(key, members[key]) for key in sorted(members))

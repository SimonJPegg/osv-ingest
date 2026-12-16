"""Domain objects for policy tests, built without a database."""

from datetime import UTC, datetime

from advisories.affected import AffectedPackage, AffectedRange, RangeEvent
from advisories.details import Severity
from advisories.selection import Finding, VulnerabilityGroup


def finding(osv_id: str, prefix: str, rank: int, label: str | None = None) -> Finding:
    """A finding with just enough set for the input builder."""
    return Finding(
        osv_id=osv_id,
        prefix=prefix,
        rank=rank,
        groups=("CVE-1",),
        modified=datetime(2024, 1, 1, tzinfo=UTC),
        summary="s",
        severity=Severity(label=label, vectors=()),
        references=(),
        matched=(
            AffectedPackage(
                ecosystem="PyPI",
                name="django",
                purl=None,
                versions=(),
                ranges=(
                    AffectedRange(
                        type="ECOSYSTEM",
                        events=(RangeEvent(kind="introduced", value="0"),),
                    ),
                ),
            ),
        ),
    )


def group() -> VulnerabilityGroup:
    """A CVE group with a GHSA primary and a PYSEC second record."""
    primary = finding("GHSA-1", "GHSA", 2, "HIGH")
    other = finding("PYSEC-1", "PYSEC", 3)
    return VulnerabilityGroup(
        key="CVE-1", display_id="CVE-1", primary=primary, records=(primary, other)
    )

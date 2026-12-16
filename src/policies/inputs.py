"""Build the document OPA sees, from the same domain objects the lookup uses."""

from collections.abc import Iterable
from typing import Any

from pydantic import AwareDatetime, BaseModel, ConfigDict

from advisories.affected import AffectedPackage
from advisories.details import Reference, Severity
from advisories.selection import Finding, VulnerabilityGroup


class PackageSubject(BaseModel):
    """The package version being checked, as we read it."""

    model_config = ConfigDict(frozen=True)

    ecosystem: str
    name: str
    version: str


class InputRecord(BaseModel):
    """One record about a vulnerability, in the names policy authors write against."""

    model_config = ConfigDict(frozen=True)

    id: str
    source: str
    rank: int
    modified: AwareDatetime
    summary: str
    severity: Severity
    references: tuple[Reference, ...]
    matched: tuple[AffectedPackage, ...]


class InputVulnerability(BaseModel):
    """One vulnerability: its display ID, group key, chosen record and the rest."""

    model_config = ConfigDict(frozen=True)

    id: str
    group: str
    primary: InputRecord
    records: tuple[InputRecord, ...]


class PolicyInput(BaseModel):
    """The whole input document; `package` is None for an advisory-only check."""

    model_config = ConfigDict(frozen=True)

    package: PackageSubject | None
    vulnerabilities: tuple[InputVulnerability, ...]

    def document(self) -> dict[str, Any]:
        """The input as plain JSON types, which is what OPA is sent."""
        return self.model_dump(mode="json")


def _record(finding: Finding) -> InputRecord:
    """Rename a finding's fields to the ones policies read (id, source)."""
    return InputRecord(
        id=finding.osv_id,
        source=finding.prefix,
        rank=finding.rank,
        modified=finding.modified,
        summary=finding.summary,
        severity=finding.severity,
        references=finding.references,
        matched=finding.matched,
    )


def _vulnerability(group: VulnerabilityGroup) -> InputVulnerability:
    """One group as the policy sees it."""
    return InputVulnerability(
        id=group.display_id,
        group=group.key,
        primary=_record(group.primary),
        records=tuple(_record(finding) for finding in group.records),
    )


def package_input(
    subject: PackageSubject, groups: Iterable[VulnerabilityGroup]
) -> PolicyInput:
    """Input for 'would this package version be blocked?'."""
    return PolicyInput(
        package=subject, vulnerabilities=tuple(_vulnerability(g) for g in groups)
    )


def advisory_input(groups: Iterable[VulnerabilityGroup]) -> PolicyInput:
    """Input for 'which policies fire on this vulnerability?': there is no package."""
    return PolicyInput(
        package=None, vulnerabilities=tuple(_vulnerability(g) for g in groups)
    )

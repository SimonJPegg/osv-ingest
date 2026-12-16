from pydantic import AwareDatetime, BaseModel, ConfigDict

from advisories.affected import AffectedPackage, affected_packages
from advisories.details import Reference, Severity, references_of, severity_of
from advisories.exceptions import RecordNotFoundError
from advisories.identity import priority_rank, source_prefix
from advisories.lookup import records_with_key
from advisories.models import Advisory
from advisories.packages import finding_for
from advisories.selection import VulnerabilityGroup, group_findings


class PackageRef(BaseModel):
    """A package named by a record, without the version detail."""

    model_config = ConfigDict(frozen=True)

    ecosystem: str
    name: str
    purl: str | None


class RecordDetail(BaseModel):
    """One stored record as the ID lookup shows it, withdrawn or not."""

    model_config = ConfigDict(frozen=True)

    osv_id: str
    prefix: str
    rank: int
    modified: AwareDatetime
    withdrawn: AwareDatetime | None
    summary: str
    severity: Severity
    references: tuple[Reference, ...]
    packages: tuple[AffectedPackage, ...]


class IdLookup(BaseModel):
    """Everything known about one ID: its records, the best one, and the packages."""

    model_config = ConfigDict(frozen=True)

    key: str
    primary: str | None
    packages: tuple[PackageRef, ...]
    records: tuple[RecordDetail, ...]


def _detail(advisory: Advisory) -> RecordDetail:
    """A stored record with its rank and PyPI packages worked out."""
    prefix = source_prefix(advisory.osv_id)
    return RecordDetail(
        osv_id=advisory.osv_id,
        prefix=prefix,
        rank=priority_rank(prefix),
        modified=advisory.modified,
        withdrawn=advisory.withdrawn,
        summary=advisory.summary,
        severity=severity_of(advisory.raw),
        references=references_of(advisory.raw),
        packages=affected_packages(advisory.raw, "PyPI"),
    )


def _package_refs(records: tuple[RecordDetail, ...]) -> tuple[PackageRef, ...]:
    """The distinct packages across live records, in name order."""
    refs = {
        PackageRef(ecosystem=p.ecosystem, name=p.name, purl=p.purl)
        for record in records
        if record.withdrawn is None
        for p in record.packages
    }
    return tuple(sorted(refs, key=lambda ref: (ref.ecosystem, ref.name)))


def lookup_id(key: str) -> IdLookup:
    """Every record that goes by this ID, best first, and the packages they affect."""
    details = [_detail(advisory) for advisory in records_with_key(key)]
    if not details:
        raise RecordNotFoundError()
    records = tuple(sorted(details, key=lambda r: (r.rank, r.osv_id)))
    live = next((r.osv_id for r in records if r.withdrawn is None), None)
    return IdLookup(
        key=key, primary=live, packages=_package_refs(records), records=records
    )


def lookup_groups(key: str) -> tuple[VulnerabilityGroup, ...]:
    """The vulnerability groups of the live records that go by this ID, for policy."""
    advisories = list(records_with_key(key))
    if not advisories:
        raise RecordNotFoundError()
    # No version is involved, so nothing "matched": the findings carry no ranges.
    live = (finding_for(a, ()) for a in advisories if a.withdrawn is None)
    return group_findings(live)

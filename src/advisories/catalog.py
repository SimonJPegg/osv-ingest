"""Every live vulnerability group, with the packages it names, for bulk policy runs."""

from pydantic import BaseModel, ConfigDict

from advisories.affected import affected_packages
from advisories.exceptions import MalformedAffectedError
from advisories.models import Advisory
from advisories.packages import finding_for
from advisories.selection import VulnerabilityGroup, group_findings


class CatalogEntry(BaseModel):
    """One vulnerability group and the PyPI packages its records affect."""

    model_config = ConfigDict(frozen=True)

    group: VulnerabilityGroup
    packages: tuple[str, ...]


def _package_names(advisory: Advisory) -> tuple[str, ...]:
    """The distinct PyPI package names a record names; none if it can't be read."""
    try:
        entries = affected_packages(advisory.raw, "PyPI")
    except MalformedAffectedError:
        # Only the display column is lost: the policy input never reads these names.
        return ()
    return tuple(sorted({entry.name for entry in entries}))


def vulnerability_catalog() -> tuple[CatalogEntry, ...]:
    """Group every live record, as the advisory check does, in group-key order."""
    findings, names = [], {}
    for advisory in Advisory.objects.filter(withdrawn__isnull=True).iterator(2000):
        findings.append(finding_for(advisory, ()))
        names[advisory.osv_id] = _package_names(advisory)
    return tuple(
        CatalogEntry(
            group=group,
            packages=tuple(
                sorted({n for finding in group.records for n in names[finding.osv_id]})
            ),
        )
        for group in group_findings(findings)
    )

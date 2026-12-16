from collections.abc import Iterable, Iterator

from django.db.models import QuerySet

from advisories.affected import AffectedPackage, affected_packages, normalise_name
from advisories.details import references_of, severity_of
from advisories.identity import group_keys, priority_rank, source_prefix
from advisories.matching import matching_entries, parse_version
from advisories.models import Advisory
from advisories.selection import Finding, VulnerabilityGroup, group_findings


def pypi_candidates(name: str) -> QuerySet[Advisory]:
    """Live records that name this PyPI package, found through the affected index."""
    # Stored names are PEP 503 normalised (checked: 0 of 32,480 aren't), so exact
    # containment is enough. A non-normalised stored name would be missed.
    entry = {"package": {"ecosystem": "PyPI", "name": name}}
    return Advisory.objects.filter(
        withdrawn__isnull=True, raw__affected__contains=[entry]
    )


def finding_for(advisory: Advisory, matched: tuple[AffectedPackage, ...]) -> Finding:
    """A finding with its rank and groups worked out from the stored record."""
    prefix = source_prefix(advisory.osv_id)
    aliases = advisory.raw.get("aliases", [])
    upstream = advisory.raw.get("upstream", [])
    return Finding(
        osv_id=advisory.osv_id,
        prefix=prefix,
        rank=priority_rank(prefix),
        groups=group_keys(advisory.osv_id, aliases, upstream),
        modified=advisory.modified,
        summary=advisory.summary,
        severity=severity_of(advisory.raw),
        references=references_of(advisory.raw),
        matched=matched,
    )


def _findings(
    advisories: Iterable[Advisory], name: str, version: str
) -> Iterator[Finding]:
    """One finding per record whose entries cover the version."""
    for advisory in advisories:
        packages = affected_packages(advisory.raw, "PyPI")
        matched = matching_entries(packages, name, version)
        if matched:
            yield finding_for(advisory, matched)


def pypi_vulnerabilities(name: str, version: str) -> tuple[VulnerabilityGroup, ...]:
    """The vulnerability groups that affect a PyPI package version, primary chosen."""
    # Fail on a bad version before the database, even when nothing would match.
    parse_version(version)
    wanted = normalise_name(name)
    findings = _findings(pypi_candidates(wanted), wanted, version)
    return group_findings(findings)

from collections.abc import Iterable


def _rank_table() -> dict[str, int]:
    """Source ranking, built per call so there is no module state."""
    tiers = (
        ("MAL",),
        ("GHSA",),
        ("PYSEC", "RUSTSEC", "GO", "NPM"),
        ("OSV",),
        ("DEBIAN-CVE", "UBUNTU-CVE"),
        ("CVE",),
        ("DSA", "DLA", "DTLA", "RHSA", "RHBA", "RHEA", "USN", "LSN"),
        ("CGA", "GSD"),
    )
    return {prefix: rank for rank, tier in enumerate(tiers, start=1) for prefix in tier}


def priority_rank(prefix: str) -> int:
    """How authoritative a source is; unknown sources rank below every known one."""
    table = _rank_table()
    return table.get(prefix, max(table.values()) + 1)


def source_prefix(osv_id: str) -> str:
    """The source an ID came from, e.g. DEBIAN-CVE for DEBIAN-CVE-2021-44228."""
    # Longest first: DEBIAN-CVE must win over any shorter prefix it starts with.
    for prefix in sorted(_rank_table(), key=len, reverse=True):
        if osv_id.startswith(f"{prefix}-"):
            return prefix
    return osv_id.split("-", maxsplit=1)[0]


def group_keys(
    osv_id: str, aliases: Iterable[str], upstream: Iterable[str]
) -> tuple[str, ...]:
    """The groups a record joins: its CVEs, else its GHSAs, else its own ID."""
    # The rule we were given: a multi-CVE record joins each CVE's group, none merged.
    ids = sorted({osv_id, *aliases, *upstream} - {""})
    for wanted in ("CVE", "GHSA"):
        found = tuple(key for key in ids if source_prefix(key) == wanted)
        if found:
            return found
    return (osv_id,)

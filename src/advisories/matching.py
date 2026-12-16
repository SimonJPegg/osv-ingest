from collections.abc import Iterable

from packaging.version import InvalidVersion, Version
from pydantic import BaseModel, ConfigDict

from advisories.affected import (
    AffectedPackage,
    AffectedRange,
    RangeEvent,
    normalise_name,
)
from advisories.exceptions import InvalidVersionError


class ParsedEvent(BaseModel):
    """A range event whose value has been read as a PEP 440 version."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    kind: str
    version: Version


def parse_version(text: str) -> Version:
    """The caller's version as PEP 440, or a specific error that means 'bad input'."""
    try:
        return Version(text)
    except InvalidVersion as exc:
        raise InvalidVersionError() from exc


def _parsed(text: str) -> Version | None:
    """A version from stored data; some feed values aren't PEP 440 and read as None."""
    try:
        return Version(text)
    except InvalidVersion:
        return None


def _parsed_events(events: tuple[RangeEvent, ...]) -> tuple[ParsedEvent, ...] | None:
    """Events in version order, or None if any can't be read (the range is unusable)."""
    versions = [_parsed(event.value) for event in events]
    if None in versions:
        return None
    ordered = [
        ParsedEvent(kind=event.kind, version=version)
        for event, version in zip(events, versions, strict=True)
        if version is not None
    ]
    # introduced sorts first at a tie, so introduced == fixed is an empty range.
    return tuple(sorted(ordered, key=lambda e: (e.version, e.kind != "introduced")))


def _apply(event: ParsedEvent, version: Version, affected: bool) -> bool:
    """Whether the version is inside an affected span once this event is applied."""
    match event.kind:
        case "introduced":
            return affected or version >= event.version
        case "fixed" | "limit":
            return affected and version < event.version
        case "last_affected":
            return affected and version <= event.version
        case _:
            return affected


def _range_affects(affected_range: AffectedRange, version: Version) -> bool:
    """Walk the sorted events once; GIT ranges and unreadable ones never match."""
    if affected_range.type != "ECOSYSTEM":
        return False
    events = _parsed_events(affected_range.events)
    affected = False
    for event in events or ():
        affected = _apply(event, version, affected)
    return affected


def package_affected(package: AffectedPackage, version: Version) -> bool:
    """True if the version is listed exactly or sits inside one of the ranges."""
    listed = any(_parsed(text) == version for text in package.versions)
    return listed or any(_range_affects(r, version) for r in package.ranges)


def _hit(package: AffectedPackage, version: Version) -> AffectedPackage | None:
    """The entry cut down to what matched: the ranges that hit, the versions equal."""
    versions = tuple(text for text in package.versions if _parsed(text) == version)
    ranges = tuple(r for r in package.ranges if _range_affects(r, version))
    if not versions and not ranges:
        return None
    return package.model_copy(update={"versions": versions, "ranges": ranges})


def matching_entries(
    packages: Iterable[AffectedPackage], name: str, version_text: str
) -> tuple[AffectedPackage, ...]:
    """The entries covering this version, cut to the ranges and versions that hit."""
    version = parse_version(version_text)
    wanted = normalise_name(name)
    hits = (_hit(package, version) for package in packages if package.name == wanted)
    return tuple(hit for hit in hits if hit is not None)

from collections.abc import Mapping
from typing import Any

from packaging.utils import canonicalize_name
from pydantic import BaseModel, ConfigDict, ValidationError

from advisories.exceptions import MalformedAffectedError


class RangeEvent(BaseModel):
    """One step in a range, e.g. introduced at 0 or fixed at 3.0.7."""

    model_config = ConfigDict(frozen=True)

    kind: str
    value: str


class AffectedRange(BaseModel):
    """An ordered list of events plus the version scheme that orders them."""

    model_config = ConfigDict(frozen=True)

    type: str
    events: tuple[RangeEvent, ...]


class AffectedPackage(BaseModel):
    """What one `affected` entry says about one package, in the shape matching needs."""

    model_config = ConfigDict(frozen=True)

    ecosystem: str
    name: str
    purl: str | None
    versions: tuple[str, ...]
    ranges: tuple[AffectedRange, ...]


def normalise_name(name: str) -> str:
    """PEP 503 form, so Django, django and Django_ all mean the same package."""
    return str(canonicalize_name(name))


def _event(raw_event: Mapping[str, Any]) -> RangeEvent | None:
    """A known event kind with a string value, else nothing (no guessing)."""
    for kind in ("introduced", "fixed", "last_affected", "limit"):
        value = raw_event.get(kind)
        if isinstance(value, str):
            return RangeEvent(kind=kind, value=value)
    return None


def _range(raw_range: Mapping[str, Any]) -> AffectedRange:
    """One range with its readable events kept in the order OSV gave them."""
    events = (_event(raw_event) for raw_event in raw_range.get("events", []))
    return AffectedRange(
        type=str(raw_range.get("type", "")),
        events=tuple(event for event in events if event is not None),
    )


def _entry(entry: Mapping[str, Any], ecosystem: str) -> AffectedPackage | None:
    """The entry as an AffectedPackage if it names a package in this ecosystem."""
    package = entry.get("package") or {}
    # Debian:12 and Debian are one ecosystem to us: the part before the colon.
    base_ecosystem = str(package.get("ecosystem", "")).split(":")[0]
    if base_ecosystem != ecosystem or not package.get("name"):
        return None
    return AffectedPackage(
        ecosystem=base_ecosystem,
        name=normalise_name(package["name"]),
        purl=package.get("purl"),
        versions=tuple(entry.get("versions", [])),
        ranges=tuple(_range(raw_range) for raw_range in entry.get("ranges", [])),
    )


def affected_packages(
    raw: Mapping[str, Any], ecosystem: str
) -> tuple[AffectedPackage, ...]:
    """This ecosystem's affected entries from a raw OSV record; others drop out."""
    try:
        entries = [_entry(entry, ecosystem) for entry in raw.get("affected", [])]
    except (AttributeError, TypeError, ValidationError) as exc:
        raise MalformedAffectedError() from exc
    return tuple(entry for entry in entries if entry is not None)

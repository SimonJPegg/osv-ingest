from collections.abc import Mapping
from typing import Any

from pydantic import BaseModel, ConfigDict


class SeverityVector(BaseModel):
    """A scoring vector as OSV publishes it, e.g. type CVSS_V3 and its vector string."""

    model_config = ConfigDict(frozen=True)

    type: str
    score: str


class Severity(BaseModel):
    """A record's severity: GHSA's label and CVSS vectors, each possibly absent."""

    model_config = ConfigDict(frozen=True)

    label: str | None
    vectors: tuple[SeverityVector, ...]


class Reference(BaseModel):
    """A link a record cites, with the kind of link (ADVISORY, FIX, WEB and so on)."""

    model_config = ConfigDict(frozen=True)

    type: str
    url: str


def _is_text(*values: Any) -> bool:
    """True when every value is a string."""
    return all(isinstance(value, str) for value in values)


def _vector(item: Any) -> SeverityVector | None:
    """A vector from one `severity` item, or None if it isn't shaped as OSV says."""
    if isinstance(item, Mapping) and _is_text(item.get("type"), item.get("score")):
        return SeverityVector(type=item["type"], score=item["score"])
    return None


def _reference(item: Any) -> Reference | None:
    """A reference from one `references` item, or None if it is malformed."""
    if isinstance(item, Mapping) and _is_text(item.get("type"), item.get("url")):
        return Reference(type=item["type"], url=item["url"])
    return None


def severity_of(raw: Mapping[str, Any]) -> Severity:
    """Severity from the fields we have, skipping anything not shaped as OSV says."""
    specific = raw.get("database_specific")
    label = specific.get("severity") if isinstance(specific, Mapping) else None
    vectors = (_vector(item) for item in raw.get("severity") or [])
    return Severity(
        label=label if isinstance(label, str) else None,
        vectors=tuple(vector for vector in vectors if vector is not None),
    )


def references_of(raw: Mapping[str, Any]) -> tuple[Reference, ...]:
    """The record's references in the order it gave them, minus malformed ones."""
    references = (_reference(item) for item in raw.get("references") or [])
    return tuple(ref for ref in references if ref is not None)

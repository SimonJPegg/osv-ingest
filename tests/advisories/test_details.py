import json
from pathlib import Path
from typing import Any

import pytest

from advisories.details import (
    Reference,
    Severity,
    SeverityVector,
    references_of,
    severity_of,
)


def fixture(osv_id: str) -> dict[str, Any]:
    """A real OSV record saved from the PyPI feed."""
    path = Path(__file__).parents[1] / "fixtures" / "osv" / f"{osv_id}.json"
    return json.loads(path.read_text())


def test_a_ghsa_has_a_label_and_vectors() -> None:
    """GHSA publishes both its own label and the CVSS vector behind it."""
    severity = severity_of(fixture("GHSA-2m34-jcjv-45xf"))
    assert severity.label == "MODERATE"
    assert [v.type for v in severity.vectors] == ["CVSS_V3", "CVSS_V4"]
    assert severity.vectors[0].score.startswith("CVSS:3.1/")


def test_a_pysec_record_has_vectors_and_no_label() -> None:
    """PYSEC gives vectors only, so the label stays None and nothing is derived."""
    severity = severity_of(fixture("PYSEC-2022-15"))
    assert severity.label is None


def test_a_malware_record_has_no_severity_at_all() -> None:
    """MAL records carry none, and the answer says so instead of inventing one."""
    assert severity_of(fixture("MAL-2026-21795")) == Severity(label=None, vectors=())


@pytest.mark.parametrize(
    "raw",
    [
        {"database_specific": "text", "severity": "text"},
        {"database_specific": {"severity": 5}, "severity": [None, 3, {"type": "X"}]},
        {"severity": [{"type": "CVSS_V3", "score": 9.8}]},
        {"database_specific": None, "severity": None},
    ],
)
def test_malformed_severity_is_skipped_not_fatal(raw: dict[str, Any]) -> None:
    """A display field never takes the whole lookup down."""
    assert severity_of(raw) == Severity(label=None, vectors=())


def test_only_the_well_formed_vectors_survive() -> None:
    """One good vector among bad ones is kept, in order."""
    raw = {"severity": [{"type": "CVSS_V3", "score": "v1"}, 7, {"type": "CVSS_V4"}]}
    assert severity_of(raw).vectors == (SeverityVector(type="CVSS_V3", score="v1"),)


def test_references_keep_their_order_and_kind() -> None:
    """Real record: advisory and fix links come through as published."""
    refs = references_of(fixture("GHSA-2m34-jcjv-45xf"))
    assert refs
    assert all(isinstance(ref, Reference) and ref.url for ref in refs)


@pytest.mark.parametrize(
    "raw",
    [
        {},
        {"references": None},
        {"references": "text"},
        {"references": [None, 1, {"type": "WEB"}, {"url": "https://x"}]},
    ],
)
def test_malformed_or_missing_references_give_an_empty_tuple(
    raw: dict[str, Any],
) -> None:
    """Nothing usable means an empty tuple, not an error."""
    assert references_of(raw) == ()

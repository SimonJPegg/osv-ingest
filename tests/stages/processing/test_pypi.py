import json
from typing import Any

import pytest

from stages.processing.ecosystems.pypi import non_normalised_names, pypi_spec
from stages.processing.schema_validation import SchemaFinding


def payload(*entries: Any) -> str:
    """A record whose `affected` list holds the given entries."""
    return json.dumps({"id": "X-1", "affected": list(entries)})


def entry(name: Any, ecosystem: str = "PyPI") -> dict[str, Any]:
    """An affected entry for one package."""
    return {"package": {"ecosystem": ecosystem, "name": name}}


@pytest.mark.parametrize("name", ["django", "typing-extensions", "a", "zope-interface"])
def test_normalised_names_are_clean(name: str) -> None:
    """Names already in PEP 503 form raise nothing."""
    assert non_normalised_names(payload(entry(name))) == ()


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("Django", "Django (expected django)"),
        ("typing_extensions", "typing_extensions (expected typing-extensions)"),
        ("Zope.Interface", "Zope.Interface (expected zope-interface)"),
        ("a--b", "a--b (expected a-b)"),
    ],
)
def test_a_name_that_is_not_normalised_is_flagged(name: str, expected: str) -> None:
    """The finding names the offender and what it should be."""
    assert non_normalised_names(payload(entry(name))) == (
        SchemaFinding(reason="non_normalised_package_name", detail=expected),
    )


def test_one_record_gives_one_finding_listing_three_names_and_a_count() -> None:
    """Records, not names: five offenders are one issue, with the rest counted."""
    entries = [entry(n) for n in ("B_1", "A_1", "C_1", "D_1", "E_1")]
    (finding,) = non_normalised_names(payload(*entries))
    assert finding.detail.startswith("A_1 (expected a-1), B_1 (expected b-1)")
    assert finding.detail.endswith("(and 2 more)")


def test_a_repeated_name_counts_once() -> None:
    """Two entries for the same bad name are one offender."""
    findings = non_normalised_names(payload(entry("Django"), entry("Django")))
    assert findings[0].detail == "Django (expected django)"


def test_other_ecosystems_names_are_not_checked() -> None:
    """NuGet and Maven names have their own rules, so they are never flagged."""
    assert non_normalised_names(payload(entry("Newtonsoft.Json", "NuGet"))) == ()


def test_the_detail_is_capped() -> None:
    """A hostile or huge name can't make an oversized issue."""
    (finding,) = non_normalised_names(payload(entry("A_" * 400)))
    assert len(finding.detail) <= 300


@pytest.mark.parametrize(
    "text",
    [
        "{}",
        "[]",
        "null",
        "not json",
        json.dumps({"affected": "text"}),
        json.dumps({"affected": [1, None, "x"]}),
        json.dumps({"affected": [{"package": "text"}, {"package": {"name": 5}}]}),
    ],
)
def test_malformed_records_are_left_to_schema_validation(text: str) -> None:
    """Shape problems are the schema check's job; this one never raises."""
    assert non_normalised_names(text) == ()


def test_the_pypi_spec_runs_the_check() -> None:
    """Wiring: the real PyPI processor runs the check, and its version is unchanged."""
    spec = pypi_spec()
    assert non_normalised_names in spec.checks
    assert spec.version == 1

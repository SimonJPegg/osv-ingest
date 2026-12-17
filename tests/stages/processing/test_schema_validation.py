import json
from typing import Any

import pytest
from jsonschema import Draft202012Validator
from jsonschema.protocols import Validator

from stages.processing.exceptions import NoOsvSchemasError, RecordParseError
from stages.processing.schema_validation import (
    SchemaFinding,
    choose_version,
    validate_schema,
)


def strict_validator() -> Validator:
    """A tiny stand-in for an OSV schema: id required, no unknown properties."""
    return Draft202012Validator(
        {
            "type": "object",
            "required": ["id"],
            "properties": {"id": {"type": "string"}, "schema_version": {}},
            "additionalProperties": False,
        }
    )


def validators(*versions: str) -> dict[str, Validator]:
    """The same stand-in schema under each requested version."""
    return {version: strict_validator() for version in versions}


def payload(**fields: Any) -> str:
    """A record that satisfies the stand-in schema, plus any extras."""
    return json.dumps({"id": "X-1"} | fields)


@pytest.mark.parametrize(
    ("declared", "expected"),
    [
        ("1.8.0", "1.8.0"),  # held exactly
        ("1.8.5", "1.8.0"),  # between: the closest older
        ("1.10.0", "1.9.0"),  # numeric, not alphabetic, ordering
        ("2.0.0", "1.9.0"),  # newer than everything: the newest
        ("1.0.0", "1.7.3"),  # older than everything: the oldest
        ("banana", "1.9.0"),  # not a version: the newest
    ],
)
def test_choose_version(declared: str, expected: str) -> None:
    assert choose_version(declared, ["1.9.0", "1.7.3", "1.8.0"]) == expected


def test_choosing_from_no_schemas_raises() -> None:
    with pytest.raises(NoOsvSchemasError):
        choose_version("1.9.0", [])


def test_a_valid_record_has_no_findings() -> None:
    assert validate_schema(payload(schema_version="1.9.0"), validators("1.9.0")) == ()


def test_an_invalid_record_gives_one_schema_invalid_finding() -> None:
    findings = validate_schema(
        payload(schema_version="1.9.0", bogus=1), validators("1.9.0")
    )

    assert [f.reason for f in findings] == ["schema_invalid"]
    assert "bogus" in findings[0].detail


def test_several_errors_are_summarised_in_one_finding() -> None:
    # Two separate errors: id has the wrong type, and "bogus" isn't allowed.
    bad = json.dumps({"id": 5, "schema_version": "1.9.0", "bogus": 1})

    (finding,) = validate_schema(bad, validators("1.9.0"))

    assert finding.reason == "schema_invalid"
    assert "(and 1 more)" in finding.detail


def test_the_same_record_always_reports_the_same_first_error() -> None:
    bad = payload(schema_version="1.9.0", b=1, a=2)

    first = validate_schema(bad, validators("1.9.0"))

    assert first == validate_schema(bad, validators("1.9.0"))


def test_a_long_message_is_cut_down() -> None:
    bad = payload(schema_version="1.9.0", **{"x" * 1000: 1})

    (finding,) = validate_schema(bad, validators("1.9.0"))

    assert len(finding.detail) <= 300


def test_an_unknown_version_is_noted_and_checked_against_the_closest_older() -> None:
    findings = validate_schema(payload(schema_version="1.8.5"), validators("1.8.0"))

    assert findings == (
        SchemaFinding(
            reason="unknown_schema_version",
            detail="1.8.5 has no schema; checked against 1.8.0",
        ),
    )


def test_an_unknown_version_and_a_bad_record_give_both_findings() -> None:
    findings = validate_schema(
        payload(schema_version="1.8.5", bogus=1), validators("1.8.0")
    )

    assert [f.reason for f in findings] == ["unknown_schema_version", "schema_invalid"]


def test_a_missing_schema_version_is_treated_as_1_0_0() -> None:
    (finding,) = validate_schema(payload(), validators("1.7.3"))

    assert finding.reason == "unknown_schema_version"
    assert finding.detail.startswith("1.0.0 ")


@pytest.mark.parametrize("bad", ["not json", ""])
def test_a_payload_that_is_not_json_raises(bad: str) -> None:
    with pytest.raises(RecordParseError):
        validate_schema(bad, validators("1.9.0"))


def test_json_that_is_not_an_object_is_a_schema_finding() -> None:
    findings = validate_schema("[]", validators("1.7.3"))

    assert [f.reason for f in findings] == ["unknown_schema_version", "schema_invalid"]

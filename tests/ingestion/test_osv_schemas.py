import json
from pathlib import Path

import pytest

from ingestion.osv_schemas import load_validators
from osv_pipeline.schema_validation import validate_schema
from tests.ingestion.codecs import osv_fixture

PYPI_FEED_VERSIONS = ["1.7.3", "1.7.5", "1.8.0", "1.9.0", "1.9.1", "1.9.2", "1.9.3"]


def test_every_released_version_is_vendored() -> None:
    held = set(load_validators())

    # 1.0.0 is what the spec assumes when a record declares no version at all.
    assert {"1.0.0", "1.9.3", *PYPI_FEED_VERSIONS} <= held
    assert len(held) == 25


@pytest.mark.parametrize("version", sorted(load_validators()))
def test_each_schema_accepts_a_minimal_record_of_its_version(version: str) -> None:
    record = {
        "id": "PYSEC-2024-1",
        "modified": "2024-01-01T00:00:00Z",
        "schema_version": version,
    }

    assert validate_schema(json.dumps(record), load_validators()) == ()


@pytest.mark.parametrize(
    "osv_id", [path.stem for path in sorted(Path("tests/fixtures/osv").glob("*.json"))]
)
def test_real_records_are_valid_under_their_declared_version(osv_id: str) -> None:
    assert validate_schema(osv_fixture(osv_id), load_validators()) == ()


def test_a_record_with_no_schema_version_is_checked_against_1_0_0() -> None:
    record = {"id": "PYSEC-2024-1", "modified": "2024-01-01T00:00:00Z"}

    assert validate_schema(json.dumps(record), load_validators()) == ()


def test_a_future_version_is_flagged_and_checked_against_the_newest() -> None:
    record = {
        "id": "PYSEC-2024-1",
        "modified": "2024-01-01T00:00:00Z",
        "schema_version": "1.10.0",
    }

    (finding,) = validate_schema(json.dumps(record), load_validators())

    assert finding.reason == "unknown_schema_version"
    assert finding.detail == "1.10.0 has no schema; checked against 1.9.3"


def test_an_unknown_property_is_flagged_by_the_real_schema() -> None:
    record = json.loads(osv_fixture("GHSA-2m34-jcjv-45xf")) | {"bogus": 1}

    (finding,) = validate_schema(json.dumps(record), load_validators())

    assert finding.reason == "schema_invalid"
    assert "bogus" in finding.detail


def test_a_malformed_timestamp_is_flagged_by_the_real_schema() -> None:
    record = json.loads(osv_fixture("GHSA-2m34-jcjv-45xf")) | {"modified": "yesterday"}

    (finding,) = validate_schema(json.dumps(record), load_validators())

    assert finding.reason == "schema_invalid"
    assert "modified" in finding.detail

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from advisories.models import Advisory, AdvisorySource
from advisories.services import StoreResult, store_advisory
from osv_pipeline.messages import ProcessedAdvisory
from tests.ingestion.codecs import osv_fixture

pytestmark = pytest.mark.django_db


def at(day: int) -> datetime:
    """A modified time; later days are newer."""
    return datetime(2026, 12, day, tzinfo=UTC)


def incoming(**overrides: Any) -> ProcessedAdvisory:
    """The real Django advisory as processed, overriding only what a test needs."""
    fields: dict[str, Any] = {
        "osv_id": "GHSA-2m34-jcjv-45xf",
        "ecosystem": "PyPI",
        "modified": at(10),
        "published": datetime(2020, 6, 5, 16, 24, 28, tzinfo=UTC),
        "summary": "XSS in Django",
        "details": "An issue was discovered in Django...",
        "schema_version": "1.9.0",
        "processor_version": 1,
        "payload": osv_fixture("GHSA-2m34-jcjv-45xf"),
    }
    return ProcessedAdvisory(**(fields | overrides))


def stored() -> Advisory:
    """The one advisory these tests create, fresh from the database."""
    return Advisory.objects.get(osv_id="GHSA-2m34-jcjv-45xf")


def test_a_new_advisory_is_created_with_its_source() -> None:
    """First sight creates both rows; the payload is stored as parsed JSON."""
    result = store_advisory(incoming())

    advisory = stored()
    assert result == StoreResult.CREATED
    assert (advisory.summary, advisory.modified, advisory.schema_version) == (
        "XSS in Django",
        at(10),
        "1.9.0",
    )
    assert advisory.raw == json.loads(osv_fixture("GHSA-2m34-jcjv-45xf"))
    [source] = advisory.sources.all()
    assert (source.ecosystem, source.modified, source.processor_version) == (
        "PyPI",
        at(10),
        1,
    )


def test_a_replay_changes_nothing() -> None:
    """Replaying a topic must be a no-op, down to the rows' updated_at."""
    store_advisory(incoming())
    before = (stored().updated_at, AdvisorySource.objects.get().updated_at)

    result = store_advisory(incoming())

    assert result == StoreResult.UNCHANGED
    assert (stored().updated_at, AdvisorySource.objects.get().updated_at) == before


def test_a_newer_record_overwrites() -> None:
    """A later `modified` is a real change upstream, so it wins."""
    store_advisory(incoming())

    result = store_advisory(incoming(modified=at(11), summary="Revised"))

    assert result == StoreResult.UPDATED
    assert (stored().summary, stored().modified) == ("Revised", at(11))
    assert AdvisorySource.objects.get().modified == at(11)


def test_an_older_record_is_ignored() -> None:
    """Out-of-order delivery must never roll an advisory back."""
    store_advisory(incoming(modified=at(11), summary="Current"))

    result = store_advisory(incoming(modified=at(10), summary="Stale"))

    assert result == StoreResult.STALE
    assert (stored().summary, AdvisorySource.objects.get().modified) == (
        "Current",
        at(11),
    )


def test_a_processor_version_bump_alone_overwrites() -> None:
    """Replaying after a logic change must apply it though `modified` is the same."""
    store_advisory(incoming())

    result = store_advisory(incoming(processor_version=2, summary="Reprocessed"))

    assert result == StoreResult.UPDATED
    assert stored().summary == "Reprocessed"
    assert AdvisorySource.objects.get().processor_version == 2


def test_an_older_processor_version_is_ignored() -> None:
    """Rolling the processor back must not undo the newer logic's output."""
    store_advisory(incoming(processor_version=2, summary="New logic"))

    result = store_advisory(incoming(processor_version=1, summary="Old logic"))

    assert result == StoreResult.STALE
    assert stored().summary == "New logic"


def test_two_ecosystems_share_one_advisory() -> None:
    """One OSV record seen by two ingest jobs is one advisory with two sources."""
    first = store_advisory(incoming(ecosystem="PyPI"))
    second = store_advisory(incoming(ecosystem="Maven"))

    assert (first, second) == (StoreResult.CREATED, StoreResult.CREATED)
    assert Advisory.objects.count() == 1
    assert sorted(s.ecosystem for s in stored().sources.all()) == ["Maven", "PyPI"]


def test_the_newest_copy_across_ecosystems_owns_the_shared_fields() -> None:
    """A lagging feed records its own slice but can't overwrite a newer copy."""
    store_advisory(incoming(ecosystem="PyPI", modified=at(11), summary="Newer"))

    result = store_advisory(
        incoming(ecosystem="Maven", modified=at(10), summary="Older")
    )

    assert result == StoreResult.CREATED
    assert (stored().summary, stored().modified) == ("Newer", at(11))
    maven = AdvisorySource.objects.get(ecosystem="Maven")
    assert maven.modified == at(10)


def test_a_withdrawn_record_is_stored_with_its_timestamp() -> None:
    """Retractions are kept; matching will exclude them, ingestion doesn't."""
    store_advisory(incoming(withdrawn=at(12), modified=at(12)))

    assert stored().withdrawn == at(12)


def test_absent_text_fields_are_stored_as_empty_strings() -> None:
    """One 'absent' value per text column: "" rather than NULL as well."""
    store_advisory(incoming(summary=None, details=None, schema_version=None))

    advisory = stored()
    assert (advisory.summary, advisory.details, advisory.schema_version) == ("", "", "")

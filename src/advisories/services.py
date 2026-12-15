import json
from enum import StrEnum
from typing import Any

from django.db import transaction

from advisories.models import Advisory, AdvisorySource
from osv_pipeline.messages import ProcessedAdvisory


class StoreResult(StrEnum):
    """What storing one ecosystem's slice did, judged against that slice's row."""

    CREATED = "created"
    UPDATED = "updated"
    UNCHANGED = "unchanged"
    STALE = "stale"

    @property
    def writes(self) -> bool:
        """Only a new or newer slice changes the database."""
        return self in (StoreResult.CREATED, StoreResult.UPDATED)


def compare(incoming: ProcessedAdvisory, stored: AdvisorySource | None) -> StoreResult:
    """Newer (modified, processor_version) wins; equal is a replay, older is stale."""
    if stored is None:
        return StoreResult.CREATED
    if incoming.modified != stored.modified:
        return _newer_or_stale(incoming.modified > stored.modified)
    # Same `modified`: only a processor version bump changes anything.
    if incoming.processor_version != stored.processor_version:
        return _newer_or_stale(incoming.processor_version > stored.processor_version)
    return StoreResult.UNCHANGED


def _newer_or_stale(is_newer: bool) -> StoreResult:
    """Name the two outcomes of a comparison that already found a difference."""
    return StoreResult.UPDATED if is_newer else StoreResult.STALE


def advisory_fields(incoming: ProcessedAdvisory) -> dict[str, Any]:
    """Advisory columns from a processed message; absent text becomes ""."""
    return {
        "modified": incoming.modified,
        "published": incoming.published,
        "withdrawn": incoming.withdrawn,
        "summary": incoming.summary or "",
        "details": incoming.details or "",
        "schema_version": incoming.schema_version or "",
        "raw": json.loads(incoming.payload),
    }


def _write_source(
    advisory: Advisory, incoming: ProcessedAdvisory, stored: AdvisorySource | None
) -> None:
    """Create or advance this ecosystem's row to the incoming version."""
    source = stored or AdvisorySource(advisory=advisory, ecosystem=incoming.ecosystem)
    source.modified = incoming.modified
    source.processor_version = incoming.processor_version
    source.save()


def _refresh_advisory(
    advisory: Advisory, incoming: ProcessedAdvisory, *, created: bool
) -> None:
    """Overwrite the shared fields unless another ecosystem holds a newer copy."""
    # A created advisory already got these fields from get_or_create's defaults.
    # >= not >: a processor version bump at the same `modified` must still apply.
    if created or incoming.modified < advisory.modified:
        return
    for field, value in advisory_fields(incoming).items():
        setattr(advisory, field, value)
    advisory.save()


@transaction.atomic
def store_advisory(incoming: ProcessedAdvisory) -> StoreResult:
    """Upsert one processed message; a replay returns UNCHANGED and writes nothing."""
    # Nested in the sink's batch transaction, atomic() is a savepoint: if this message
    # raises DataError, only its writes roll back and the batch carries on.
    # select_for_update() holds a lock on the advisory row until the batch commits, so
    # two sinks handling the same advisory take turns.
    advisory, created = Advisory.objects.select_for_update().get_or_create(
        osv_id=incoming.osv_id, defaults=advisory_fields(incoming)
    )
    stored = None if created else _stored_source(advisory, incoming.ecosystem)
    result = compare(incoming, stored)
    if result.writes:
        _write_source(advisory, incoming, stored)
        _refresh_advisory(advisory, incoming, created=created)
    return result


def _stored_source(advisory: Advisory, ecosystem: str) -> AdvisorySource | None:
    """This ecosystem's row for an advisory, locked for the rest of the transaction."""
    return (
        AdvisorySource.objects.select_for_update()
        .filter(advisory=advisory, ecosystem=ecosystem)
        .first()
    )

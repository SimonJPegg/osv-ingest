from collections.abc import Callable

from pydantic import BaseModel, ConfigDict, ValidationError

from messaging.messages import ProcessedAdvisory, RawRecord
from stages.processing.exceptions import RecordIdMismatchError, RecordParseError
from stages.processing.schema import OsvRecord
from stages.processing.schema_validation import SchemaFinding


class ProcessorSpec(BaseModel):
    """Identifies a processor: the ecosystem slice it emits and its logic version."""

    model_config = ConfigDict(frozen=True)

    ecosystem: str
    version: int
    # Ecosystem-specific data-quality checks; their findings become issues.
    checks: tuple[Callable[[str], tuple[SchemaFinding, ...]], ...] = ()


def parse_record(payload: str) -> OsvRecord:
    """Validate raw JSON as OSV; bad JSON and bad fields are the same failure here."""
    try:
        return OsvRecord.model_validate_json(payload)
    except ValidationError as exc:
        raise RecordParseError() from exc


def process(raw: RawRecord, spec: ProcessorSpec) -> ProcessedAdvisory:
    """Turn one raw record into this ecosystem's processed view of it."""
    record = parse_record(raw.payload)
    # The raw key came from the export filename; a mismatch means a mis-keyed record.
    if record.id != raw.osv_id:
        raise RecordIdMismatchError()
    return ProcessedAdvisory(
        osv_id=record.id,
        ecosystem=spec.ecosystem,
        modified=record.modified,
        published=record.published,
        withdrawn=record.withdrawn,
        summary=record.summary,
        details=record.details,
        schema_version=record.schema_version,
        processor_version=spec.version,
        payload=raw.payload,
    )


def processed_key(advisory: ProcessedAdvisory) -> str:
    """Key per ecosystem slice, so two ingest jobs never overwrite each other."""
    return f"{advisory.ecosystem}/{advisory.osv_id}"

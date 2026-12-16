import json
import zipfile
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

from osv_pipeline.messages import RawRecord


def read_modified(payload: str) -> datetime | None:
    """Best-effort `modified` for the cursor; judging records is the processor's job."""
    try:
        parsed = datetime.fromisoformat(json.loads(payload)["modified"])
    except ValueError, KeyError, TypeError:
        # ValueError covers bad JSON and bad dates; the others, non-object payloads.
        return None
    # A naive timestamp can't be ordered against UTC ones, so treat it as unreadable.
    return parsed if parsed.tzinfo is not None else None


def to_raw_record(
    entry_name: str,
    payload: str,
    *,
    ecosystem: str,
    source: str,
    run_id: int | None,
    fetched_at: datetime,
) -> RawRecord:
    """Wrap one export entry; the key comes from the filename, not the payload."""
    return RawRecord(
        osv_id=Path(entry_name).stem,
        ecosystem=ecosystem,
        modified=read_modified(payload),
        fetched_at=fetched_at,
        source=source,
        ingest_run_id=run_id,
        payload=payload,
    )


def read_zip_records(
    zip_path: Path,
    *,
    ecosystem: str,
    run_id: int | None,
    source: str | None = None,
) -> Iterator[RawRecord]:
    """Stream an OSV export zip one record at a time, never all in memory."""
    fetched_at = datetime.now(UTC)
    with zipfile.ZipFile(zip_path) as archive:
        for name in archive.namelist():
            if not name.endswith(".json"):
                continue
            # OSV is UTF-8; replacing bad bytes keeps one corrupt record from
            # failing the run, and the processor will still see it.
            payload = archive.read(name).decode("utf-8", errors="replace")
            yield to_raw_record(
                name,
                payload,
                ecosystem=ecosystem,
                source=source or str(zip_path),
                run_id=run_id,
                fetched_at=fetched_at,
            )

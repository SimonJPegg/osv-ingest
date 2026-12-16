"""Run a draft policy over every advisory and list the ones it would block."""

import time
from collections.abc import Callable, Iterable
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict

from advisories.catalog import CatalogEntry
from policies.exceptions import (
    ImpactEvaluationError,
    OpaEvaluationError,
    RegoCompileError,
)
from policies.inputs import advisory_input
from policies.opa import OpaClient
from policies.rego import adjust_errors, full_rego, scratch_id, scratch_package


class ImpactRow(BaseModel):
    """One advisory the draft would block, with why."""

    model_config = ConfigDict(frozen=True)

    id: str
    primary: str
    source: str
    severity: str | None
    summary: str
    records: tuple[str, ...]
    packages: tuple[str, ...]
    reasons: tuple[Any, ...]


class ImpactResult(BaseModel):
    """The rows found, and how far the scan got, so a partial answer says so."""

    model_config = ConfigDict(frozen=True)

    rows: tuple[ImpactRow, ...]
    scanned: int
    total: int
    capped: bool
    timed_out: bool


def _row(entry: CatalogEntry, reasons: tuple[Any, ...]) -> ImpactRow:
    """Shape one blocked group for the table."""
    group = entry.group
    return ImpactRow(
        id=group.display_id,
        primary=group.primary.osv_id,
        source=group.primary.prefix,
        severity=group.primary.severity.label,
        summary=group.primary.summary,
        records=tuple(f.osv_id for f in group.records),
        packages=entry.packages,
        reasons=reasons,
    )


def _deny(client: OpaClient, name: str, entry: CatalogEntry) -> tuple[Any, ...]:
    """Evaluate the draft on one group; a runtime error names the advisory."""
    document = advisory_input([entry.group]).document()
    try:
        return client.deny(name, document, namespace="scratch")
    except OpaEvaluationError as exc:
        raise ImpactEvaluationError(entry.group.display_id) from exc


def _scan(
    client: OpaClient,
    name: str,
    entries: tuple[CatalogEntry, ...],
    cap: int,
    expired: Callable[[], bool],
) -> ImpactResult:
    """Walk the catalog until it ends, the cap is hit, or time runs out."""
    rows: list[ImpactRow] = []
    scanned = 0
    for entry in entries:
        if expired():
            return _result(rows, scanned, len(entries), capped=False, timed_out=True)
        reasons = _deny(client, name, entry)
        scanned += 1
        if reasons:
            rows.append(_row(entry, reasons))
        if len(rows) == cap:
            return _result(rows, scanned, len(entries), capped=True, timed_out=False)
    return _result(rows, scanned, len(entries), capped=False, timed_out=False)


def _result(
    rows: Iterable[ImpactRow],
    scanned: int,
    total: int,
    *,
    capped: bool,
    timed_out: bool,
) -> ImpactResult:
    """Freeze a scan's outcome."""
    return ImpactResult(
        rows=tuple(rows),
        scanned=scanned,
        total=total,
        capped=capped,
        timed_out=timed_out,
    )


def preview_impact(
    client: OpaClient,
    body: str,
    entries: tuple[CatalogEntry, ...],
    *,
    cap: int,
    seconds: float,
    clock: Callable[[], float] = time.monotonic,
) -> ImpactResult:
    """Install the draft under a scratch name, scan the catalog, always remove it."""
    name = f"impact_{uuid4().hex[:12]}"
    package = scratch_package(name)
    try:
        client.put_policy(scratch_id(name), full_rego(package, body))
    except RegoCompileError as exc:
        raise RegoCompileError(adjust_errors(exc.errors, package)) from exc
    deadline = clock() + seconds
    try:
        return _scan(client, name, entries, cap, lambda: clock() >= deadline)
    finally:
        client.delete_policy(scratch_id(name))

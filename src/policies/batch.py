"""Check many package versions in one request, with a summary."""

from collections import Counter
from collections.abc import Iterable

from pydantic import BaseModel, ConfigDict

from advisories.affected import normalise_name
from advisories.exceptions import InvalidVersionError
from advisories.packages import pypi_vulnerabilities
from policies.evaluation import PackageVerdict, check_package
from policies.inputs import PackageSubject
from policies.opa import OpaClient


class PackageRequest(BaseModel):
    """One package version as the caller submitted it, before we've judged it."""

    model_config = ConfigDict(frozen=True)

    ecosystem: str
    name: str
    version: str


class BatchError(BaseModel):
    """One item we couldn't check, so the rest of the batch still gets answers."""

    model_config = ConfigDict(frozen=True)

    package: PackageRequest
    error: str


class BatchSummary(BaseModel):
    """Counts over a batch: how many were blocked, failed, and which policy blocked."""

    model_config = ConfigDict(frozen=True)

    total: int
    blocked: int
    errors: int
    by_policy: dict[str, int]


class BatchResult(BaseModel):
    """Every item's answer, in request order, and the summary."""

    model_config = ConfigDict(frozen=True)

    results: tuple[PackageVerdict | BatchError, ...]
    summary: BatchSummary


def check_one(
    client: OpaClient, active: Iterable[str], request: PackageRequest
) -> PackageVerdict:
    """Look up the package's vulnerabilities, then ask each active policy."""
    groups = pypi_vulnerabilities(request.name, request.version)
    subject = PackageSubject(
        ecosystem="PyPI", name=normalise_name(request.name), version=request.version
    )
    return check_package(client, active, subject, groups)


def _item(
    client: OpaClient, active: tuple[str, ...], request: PackageRequest
) -> PackageVerdict | BatchError:
    """One item's verdict, or an error entry for a mistake that is the caller's."""
    if request.ecosystem != "PyPI":
        return BatchError(package=request, error="only the PyPI ecosystem is supported")
    try:
        return check_one(client, active, request)
    except InvalidVersionError as exc:
        return BatchError(package=request, error=str(exc))


def summarise(results: Iterable[PackageVerdict | BatchError]) -> BatchSummary:
    """Count blocked packages, errors, and how many packages each policy blocked."""
    items = tuple(results)
    verdicts = [r for r in items if isinstance(r, PackageVerdict)]
    by_policy = Counter(p.name for v in verdicts for p in v.policies if p.blocked)
    return BatchSummary(
        total=len(items),
        blocked=sum(v.blocked for v in verdicts),
        errors=len(items) - len(verdicts),
        by_policy=dict(sorted(by_policy.items())),
    )


def check_batch(
    client: OpaClient, active: tuple[str, ...], requests: Iterable[PackageRequest]
) -> BatchResult:
    """Check each requested package; a bad item is an entry, not a failed request."""
    results = tuple(_item(client, active, request) for request in requests)
    return BatchResult(results=results, summary=summarise(results))

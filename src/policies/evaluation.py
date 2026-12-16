"""Run the enabled policies over a built input and say what each one decided."""

from collections.abc import Iterable
from typing import Any

from pydantic import BaseModel, ConfigDict

from advisories.selection import VulnerabilityGroup
from policies.exceptions import OpaEvaluationError, PolicyFailedError
from policies.inputs import PackageSubject, PolicyInput, advisory_input, package_input
from policies.opa import OpaClient
from policies.services import reconcile


class PolicyVerdict(BaseModel):
    """One policy's decision, with the reasons exactly as its author wrote them."""

    model_config = ConfigDict(frozen=True)

    name: str
    blocked: bool
    reasons: tuple[Any, ...]


class PackageVerdict(BaseModel):
    """Whether a package version would be blocked, and which policies say so."""

    model_config = ConfigDict(frozen=True)

    package: PackageSubject
    blocked: bool
    policies: tuple[PolicyVerdict, ...]


class AdvisoryVerdict(BaseModel):
    """Which policies fire on the vulnerabilities behind an advisory ID."""

    model_config = ConfigDict(frozen=True)

    id: str
    blocked: bool
    policies: tuple[PolicyVerdict, ...]
    vulnerabilities: tuple[str, ...]


def prepare(client: OpaClient) -> tuple[str, ...]:
    """Reconcile OPA with Postgres and return the policy names to evaluate."""
    return reconcile(client).active


def _verdict(client: OpaClient, name: str, document: dict[str, Any]) -> PolicyVerdict:
    """Ask OPA for one policy's `deny` set; a runtime error names the policy."""
    try:
        reasons = client.deny(name, document)
    except OpaEvaluationError as exc:
        raise PolicyFailedError(name) from exc
    return PolicyVerdict(name=name, blocked=bool(reasons), reasons=reasons)


def evaluate(
    client: OpaClient, active: Iterable[str], policy_input: PolicyInput
) -> tuple[PolicyVerdict, ...]:
    """Every active policy's verdict on one input, in name order."""
    document = policy_input.document()
    return tuple(_verdict(client, name, document) for name in sorted(active))


def check_package(
    client: OpaClient,
    active: Iterable[str],
    subject: PackageSubject,
    groups: Iterable[VulnerabilityGroup],
) -> PackageVerdict:
    """Would this package version be blocked, and by which policies."""
    verdicts = evaluate(client, active, package_input(subject, groups))
    return PackageVerdict(
        package=subject,
        blocked=any(v.blocked for v in verdicts),
        policies=verdicts,
    )


def check_advisory(
    client: OpaClient,
    active: Iterable[str],
    key: str,
    groups: tuple[VulnerabilityGroup, ...],
) -> AdvisoryVerdict:
    """Which policies fire on the vulnerabilities behind this advisory ID."""
    verdicts = evaluate(client, active, advisory_input(groups))
    return AdvisoryVerdict(
        id=key,
        blocked=any(v.blocked for v in verdicts),
        policies=verdicts,
        vulnerabilities=tuple(g.display_id for g in groups),
    )

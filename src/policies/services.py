from collections.abc import Mapping

from loguru import logger
from pydantic import BaseModel, ConfigDict

from policies.exceptions import PolicyBrokenError, RegoCompileError
from policies.models import Policy
from policies.opa import OpaClient
from policies.rego import (
    adjust_errors,
    full_rego,
    policy_id,
    policy_package,
    scratch_id,
    scratch_package,
)


class SyncReport(BaseModel):
    """What a reconcile changed in OPA, for logs, the command and the admin."""

    model_config = ConfigDict(frozen=True)

    pushed: tuple[str, ...]
    deleted: tuple[str, ...]
    unchanged: int
    # Enabled policy names as read for this reconcile, so a check evaluates exactly
    # what was pushed even if someone toggles a policy a moment later.
    active: tuple[str, ...]


def validate_body(client: OpaClient, name: str, body: str) -> None:
    """Compile a draft under a scratch package, because OPA has no dry run."""
    package = scratch_package(name)
    try:
        client.put_policy(scratch_id(name), full_rego(package, body))
    except RegoCompileError as exc:
        raise RegoCompileError(adjust_errors(exc.errors, package)) from exc
    # Only reached when the draft was installed, so there is something to remove.
    client.delete_policy(scratch_id(name))


def desired_policies() -> Mapping[str, str]:
    """Return the Rego text OPA should hold, by policy ID, from enabled rows."""
    return {
        policy_id(policy.name): full_rego(policy_package(policy.name), policy.body)
        for policy in Policy.objects.filter(enabled=True)
    }


def _pushes(
    desired: Mapping[str, str], installed: Mapping[str, str]
) -> Mapping[str, str]:
    """Pick the policies that are missing from OPA or differ from Postgres."""
    return {pid: text for pid, text in desired.items() if installed.get(pid) != text}


def _extras(
    desired: Mapping[str, str], installed: Mapping[str, str]
) -> tuple[str, ...]:
    """Pick installed policies under our prefix that Postgres no longer wants."""
    return tuple(
        sorted(
            pid
            for pid in installed
            if pid.startswith("policies/") and pid not in desired
        )
    )


def _push(client: OpaClient, pid: str, text: str) -> None:
    """Install one stored policy, naming it if it no longer compiles."""
    name = pid.removeprefix("policies/")
    try:
        client.put_policy(pid, text)
    except RegoCompileError as exc:
        errors = adjust_errors(exc.errors, policy_package(name))
        logger.error("stored policy {} does not compile: {}", name, errors)
        raise PolicyBrokenError(name, errors) from exc


def reconcile(client: OpaClient) -> SyncReport:
    """Make OPA hold exactly the enabled policies, because OPA forgets on restart."""
    desired = desired_policies()
    installed = client.list_policies()
    pushes = _pushes(desired, installed)
    extras = _extras(desired, installed)
    for pid, text in pushes.items():
        _push(client, pid, text)
    for pid in extras:
        client.delete_policy(pid)
    logger.info("OPA reconciled: pushed={} deleted={}", sorted(pushes), extras)
    return SyncReport(
        pushed=tuple(sorted(pushes)),
        deleted=extras,
        unchanged=len(desired) - len(pushes),
        active=tuple(sorted(pid.removeprefix("policies/") for pid in desired)),
    )

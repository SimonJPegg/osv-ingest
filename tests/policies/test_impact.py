import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from advisories.catalog import CatalogEntry
from advisories.selection import VulnerabilityGroup
from policies.exceptions import (
    ImpactEvaluationError,
    OpaUnavailableError,
    RegoCompileError,
    RegoError,
)
from policies.impact import preview_impact
from tests.policies.builders import finding
from tests.policies.fake_opa import client_for, fake_opa, unreachable


def entry(osv_id: str, packages: tuple[str, ...] = ("django",)) -> CatalogEntry:
    """A catalog entry whose group is just this one GHSA record."""
    record = finding(osv_id, "GHSA", 2, "HIGH")
    group = VulnerabilityGroup(
        key=osv_id, display_id=osv_id, primary=record, records=(record,)
    )
    return CatalogEntry(group=group, packages=packages)


def entries(count: int) -> tuple[CatalogEntry, ...]:
    """Entries GHSA-0, GHSA-1, ... in order."""
    return tuple(entry(f"GHSA-{n}") for n in range(count))


def opa_blocking(
    blocked: set[str],
    broken: set[str] | None = None,
    store: dict[str, str] | None = None,
) -> Callable[[httpx.Request], httpx.Response]:
    """A fake OPA that denies the listed advisories and fails on the broken ones."""
    inner = fake_opa(store if store is not None else {})

    def handler(request: httpx.Request) -> httpx.Response:
        if not request.url.path.startswith("/v1/data/"):
            return inner(request)
        shown = json.loads(request.content)["input"]["vulnerabilities"][0]["id"]
        if shown in (broken or set()):
            return httpx.Response(500, json={"code": "internal_error"})
        result = [{"message": f"blocked {shown}"}] if shown in blocked else []
        return httpx.Response(200, json={"result": result})

    return handler


def scan(
    handler: Callable[[httpx.Request], httpx.Response],
    catalog: tuple[CatalogEntry, ...],
    cap: int = 100,
    seconds: float = 60,
    clock: Callable[[], float] | None = None,
) -> Any:
    """Run a preview with the draft body fixed, since the fake ignores it."""
    kwargs: dict[str, Any] = {"cap": cap, "seconds": seconds}
    if clock:
        kwargs["clock"] = clock
    return preview_impact(client_for(handler), "deny := set()\n", catalog, **kwargs)


def test_rows_are_the_advisories_the_draft_blocks() -> None:
    result = scan(opa_blocking({"GHSA-1", "GHSA-3"}), entries(5))

    assert [r.id for r in result.rows] == ["GHSA-1", "GHSA-3"]
    assert result.rows[0].reasons == ({"message": "blocked GHSA-1"},)
    assert (result.scanned, result.total) == (5, 5)
    assert (result.capped, result.timed_out) == (False, False)


def test_a_row_carries_what_the_table_shows() -> None:
    result = scan(opa_blocking({"GHSA-0"}), (entry("GHSA-0", ("django", "flask")),))

    (row,) = result.rows
    assert (row.primary, row.source, row.severity) == ("GHSA-0", "GHSA", "HIGH")
    assert row.records == ("GHSA-0",)
    assert row.packages == ("django", "flask")


def test_the_scan_stops_at_the_cap_and_says_more_may_exist() -> None:
    everything = {f"GHSA-{n}" for n in range(10)}

    result = scan(opa_blocking(everything), entries(10), cap=3)

    assert [r.id for r in result.rows] == ["GHSA-0", "GHSA-1", "GHSA-2"]
    assert (result.scanned, result.capped) == (3, True)


def test_exactly_the_cap_with_nothing_left_is_still_reported_as_capped() -> None:
    result = scan(opa_blocking({"GHSA-0", "GHSA-1"}), entries(2), cap=2)

    assert (len(result.rows), result.capped) == (2, True)


def test_nothing_blocked_is_an_empty_complete_scan() -> None:
    result = scan(opa_blocking(set()), entries(4))

    assert (result.rows, result.scanned, result.capped, result.timed_out) == (
        (),
        4,
        False,
        False,
    )


def test_an_empty_catalog_is_an_empty_result() -> None:
    result = scan(opa_blocking(set()), ())

    assert (result.rows, result.scanned, result.total) == ((), 0, 0)


def test_running_out_of_time_returns_what_was_found_and_says_so() -> None:
    ticks = iter([0.0, 0.1, 0.2, 99.0, 99.0, 99.0])

    result = scan(
        opa_blocking({"GHSA-0", "GHSA-1", "GHSA-2"}),
        entries(10),
        seconds=5,
        clock=lambda: next(ticks),
    )

    assert result.timed_out is True
    assert result.scanned == 2
    assert [r.id for r in result.rows] == ["GHSA-0", "GHSA-1"]


def test_a_runtime_error_fails_the_preview_and_names_the_advisory() -> None:
    with pytest.raises(ImpactEvaluationError) as caught:
        scan(opa_blocking(set(), broken={"GHSA-2"}), entries(5))

    assert caught.value.vulnerability == "GHSA-2"
    assert str(caught.value) == "the policy failed while evaluating GHSA-2"


def test_a_compile_error_has_rows_in_the_authors_text() -> None:
    with pytest.raises(RegoCompileError) as caught:
        preview_impact(
            client_for(fake_opa({})),
            "a := 1\nBROKEN\n",
            entries(2),
            cap=100,
            seconds=60,
        )

    assert caught.value.errors == (RegoError(message="rego_parse_error", row=2),)


def test_the_scratch_policy_is_removed_after_success_and_after_failure() -> None:
    store: dict[str, str] = {}

    scan(opa_blocking({"GHSA-0"}, store=store), entries(2))
    with pytest.raises(ImpactEvaluationError):
        scan(opa_blocking(set(), broken={"GHSA-1"}, store=store), entries(2))

    assert store == {}


def test_opa_being_down_raises() -> None:
    with pytest.raises(OpaUnavailableError):
        scan(unreachable, entries(2))


def test_the_input_is_one_group_with_no_package() -> None:
    seen: list[Any] = []
    inner = opa_blocking(set())

    def spying(request: httpx.Request) -> httpx.Response:
        if request.url.path.startswith("/v1/data/"):
            seen.append(json.loads(request.content)["input"])
        return inner(request)

    scan(spying, entries(1))

    assert seen[0]["package"] is None
    assert [v["id"] for v in seen[0]["vulnerabilities"]] == ["GHSA-0"]

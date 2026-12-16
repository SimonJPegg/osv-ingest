import pytest

from policies.exceptions import RegoError
from policies.rego import (
    adjust_errors,
    full_rego,
    has_package_line,
    policy_id,
    policy_package,
    scratch_package,
)


def test_full_rego_puts_the_header_on_one_line_before_the_body() -> None:
    assert full_rego("policies.x", "deny := 1\n") == "package policies.x\ndeny := 1\n"


def test_names_map_to_packages_and_ids() -> None:
    assert policy_package("block_x") == "policies.block_x"
    assert scratch_package("block_x") == "scratch.block_x"
    assert policy_id("block_x") == "policies/block_x"


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ("package foo\ndeny := 1", True),
        ("  package foo", True),
        ("x := 1\npackage foo", True),
        ("# package comment\ndeny := 1", False),
        ('msg := "a package here"', False),
        ("packaged := 1", False),
    ],
)
def test_has_package_line(body: str, expected: bool) -> None:
    assert has_package_line(body) is expected


@pytest.mark.parametrize(
    ("opa_row", "body_row"),
    [(2, 1), (4, 3), (1, None), (0, None), (None, None)],
)
def test_adjust_errors_shifts_rows_past_the_header(
    opa_row: int | None, body_row: int | None
) -> None:
    errors = (RegoError(message="boom", row=opa_row),)

    adjusted = adjust_errors(errors, "policies.x")

    assert adjusted == (RegoError(message="boom", row=body_row),)

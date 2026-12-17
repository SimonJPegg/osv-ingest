import json

from packaging.utils import canonicalize_name

from stages.processing.process import ProcessorSpec
from stages.processing.schema_validation import SchemaFinding


def _listed_names(record: object) -> tuple[str, ...]:
    """PyPI package names a record lists, however malformed the rest of it is."""
    affected = record.get("affected") if isinstance(record, dict) else None
    entries = affected if isinstance(affected, list) else []
    packages = (e.get("package") for e in entries if isinstance(e, dict))
    return tuple(
        p["name"]
        for p in packages
        if isinstance(p, dict)
        and p.get("ecosystem") == "PyPI"
        and isinstance(p.get("name"), str)
    )


def _names_detail(names: list[str]) -> str:
    """Up to three offenders with their normal form, then a count of the rest."""
    shown = ", ".join(f"{n} (expected {canonicalize_name(n)})" for n in names[:3])
    more = f" (and {len(names) - 3} more)" if len(names) > 3 else ""
    return (shown + more)[:300]


def non_normalised_names(payload: str) -> tuple[SchemaFinding, ...]:
    """Flag PyPI names that aren't in PEP 503 form, which the read side relies on."""
    try:
        record = json.loads(payload)
    except json.JSONDecodeError:
        # process() has already accepted this payload, so this can't happen in the
        # processor. Returning nothing keeps the check safe to call on its own.
        return ()
    bad = sorted({n for n in _listed_names(record) if canonicalize_name(n) != n})
    if not bad:
        return ()
    detail = _names_detail(bad)
    return (SchemaFinding(reason="non_normalised_package_name", detail=detail),)


def pypi_spec() -> ProcessorSpec:
    """PyPI's processor. Bump the version whenever its output would change."""
    # The read side matches stored names exactly, so a name that isn't normalised
    # would be silently missed. This makes that visible as an issue instead.
    return ProcessorSpec(ecosystem="PyPI", version=1, checks=(non_normalised_names,))

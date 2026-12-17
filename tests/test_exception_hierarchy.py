import importlib
import inspect

import pytest
from django.core.exceptions import ValidationError

from osv_errors import (
    InfrastructureError,
    OsvError,
    RecordError,
    RequestError,
    StateError,
)

CATEGORIES = (RecordError, InfrastructureError, RequestError, StateError)

# Every module that defines errors the project raises on purpose.
ERROR_MODULES = (
    "messaging.exceptions",
    "ingestion.exceptions",
    "stages.processing.exceptions",
    "advisories.exceptions",
    "policies.exceptions",
)

# What each error means to a handler. A new error must be added here, and the test
# below fails until it is: a wrong category changes whether a record is lost.
EXPECTED = {
    "messaging.exceptions": {
        "PublishIncompleteError": InfrastructureError,
        "MessageSerialisationError": RecordError,
        "SchemaNotFoundError": StateError,
        "MessageDeserialisationError": RecordError,
        "MissingMessagePositionError": InfrastructureError,
    },
    "ingestion.exceptions": {
        "BaselineExistsError": StateError,
        "NoBaselineError": StateError,
        "FeedUnavailableError": InfrastructureError,
        "RecordFetchError": RecordError,
        "ExportDownloadError": InfrastructureError,
        "IngestAlreadyRunningError": StateError,
    },
    "stages.processing.exceptions": {
        "RecordParseError": RecordError,
        "RecordIdMismatchError": RecordError,
        "NoOsvSchemasError": StateError,
    },
    "advisories.exceptions": {
        "InvalidVersionError": RequestError,
        "MalformedAffectedError": RecordError,
        "RecordNotFoundError": RequestError,
    },
    "policies.exceptions": {
        "OpaUnavailableError": InfrastructureError,
        "OpaEvaluationError": StateError,
        "RegoCompileError": StateError,
        "PolicyBrokenError": StateError,
        "PolicyFailedError": StateError,
        "InvalidPreviewRequestError": RequestError,
        "PreviewNotJsonError": RequestError,
        "PreviewNotObjectError": RequestError,
        "PreviewPolicyMissingError": RequestError,
        "PreviewPolicyTooLongError": RequestError,
        "ImpactEvaluationError": RequestError,
    },
}

# A Django ValidationError, because a model validator must raise that type. It is
# turned into a form error and never reaches the handlers the categories exist for.
OUTSIDE_THE_HIERARCHY = {"policies.exceptions": {"PackageLineError"}}


def defined_errors(module_name: str) -> dict[str, type[Exception]]:
    """Every exception class defined in a module, by name."""
    module = importlib.import_module(module_name)
    return {
        name: cls
        for name, cls in inspect.getmembers(module, inspect.isclass)
        if issubclass(cls, Exception) and cls.__module__ == module_name
    }


@pytest.mark.parametrize("module_name", ERROR_MODULES)
def test_every_error_is_listed_with_a_category(module_name: str) -> None:
    found = set(defined_errors(module_name))
    listed = set(EXPECTED[module_name]) | OUTSIDE_THE_HIERARCHY.get(module_name, set())

    assert found == listed


@pytest.mark.parametrize(
    ("module_name", "name", "category"),
    [
        (module_name, name, category)
        for module_name, errors in EXPECTED.items()
        for name, category in errors.items()
    ],
)
def test_each_error_is_in_exactly_its_category(
    module_name: str, name: str, category: type[OsvError]
) -> None:
    error = defined_errors(module_name)[name]

    assert issubclass(error, category)
    assert [c for c in CATEGORIES if issubclass(error, c)] == [category]


def test_the_categories_do_not_overlap() -> None:
    for first in CATEGORIES:
        for second in CATEGORIES:
            assert first is second or not issubclass(first, second)


def test_the_one_error_outside_the_hierarchy_is_a_validation_error() -> None:
    errors = defined_errors("policies.exceptions")

    assert issubclass(errors["PackageLineError"], ValidationError)

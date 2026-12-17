"""Test collection rules shared by the whole suite."""

import pytest


def uses_database(item: pytest.Item) -> bool:
    """Say whether a test needs Postgres: a django_db mark or a database fixture."""
    database_fixtures = {"db", "transactional_db", "admin_client", "admin_user"}
    fixtures = set(getattr(item, "fixturenames", ()))
    return item.get_closest_marker("django_db") is not None or bool(
        fixtures & database_fixtures
    )


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Mark database tests as integration, so a plain pytest run needs no services."""
    for item in items:
        if uses_database(item):
            item.add_marker(pytest.mark.integration)

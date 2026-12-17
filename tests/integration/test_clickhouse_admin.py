"""The admin over ClickHouse, in a throwaway test_osv database on the real server."""

from datetime import UTC, datetime

import pytest
from django.db import connections
from django.db.backends.utils import CursorWrapper
from django.test import Client
from django.test.utils import CaptureQueriesContext
from django.urls import reverse

from ingestion.models import IngestionIssue
from tests.ingestion.clickhouse_ddl import ingest_issues_ddl

# transaction=True because ClickHouse has no transactions. A non-transactional test
# can't roll it back, so Django flushes every database the test names after it, and
# that empties Postgres too: the seeded policies go, and a later test that expects them
# fails. Marked transactional, these tests are sorted after every test that runs inside
# a transaction (Django's documented order), so nothing that needs the seeds runs on
# the flushed database.
pytestmark = [
    pytest.mark.integration,
    pytest.mark.django_db(databases=["default", "clickhouse"], transaction=True),
]

LIST_URL = "admin:ingestion_ingestionissue_changelist"


@pytest.fixture(autouse=True)
def table() -> None:
    """Create the table in the test database; the schema is init.sql's, not Django's."""
    cursor: CursorWrapper = connections["clickhouse"].cursor()
    cursor.execute(ingest_issues_ddl())


def issue(offset: int, **overrides: object) -> IngestionIssue:
    """One row, as the materialized views would have written it."""
    fields: dict[str, object] = {
        "occurred_at": datetime(2026, 12, 14, 13, 0, tzinfo=UTC),
        "outcome": "accepted",
        "stage": "pypi-processor",
        "reason": "schema_invalid",
        "detail": "/: Additional properties are not allowed",
        "osv_id": f"GHSA-{offset:04d}",
        "ecosystem": "PyPI",
        "source_topic": "",
        "kafka_topic": "osv.issues",
        "kafka_partition": 0,
        "kafka_offset": offset,
    }
    return IngestionIssue(**(fields | overrides))


def test_issues_are_listed(admin_client: Client) -> None:
    IngestionIssue.objects.bulk_create([issue(1), issue(2)])

    response = admin_client.get(reverse(LIST_URL))

    assert response.status_code == 200
    assert "GHSA-0001" in response.content.decode()


def listed(client: Client, **query: str) -> str:
    """The list page's HTML for a filter or search."""
    response = client.get(reverse(LIST_URL), query)
    assert response.status_code == 200
    return response.content.decode()


def test_the_list_filters_by_outcome(admin_client: Client) -> None:
    IngestionIssue.objects.bulk_create(
        [issue(1), issue(2, outcome="rejected", reason="RecordParseError")]
    )

    shown = listed(admin_client, outcome="rejected")

    assert "GHSA-0002" in shown
    assert "GHSA-0001" not in shown


def test_search_matches_an_osv_id_prefix(admin_client: Client) -> None:
    IngestionIssue.objects.bulk_create([issue(1, osv_id="DEMO-SCHEMA-1"), issue(2)])

    shown = listed(admin_client, q="DEMO-S")

    assert "DEMO-SCHEMA-1" in shown
    assert "GHSA-0002" not in shown


def test_issues_cannot_be_added(admin_client: Client) -> None:
    response = admin_client.get(reverse("admin:ingestion_ingestionissue_add"))

    assert response.status_code == 403


def test_rows_do_not_link_to_a_change_page(admin_client: Client) -> None:
    """The key isn't unique, so a change URL could open the wrong row."""
    IngestionIssue.objects.bulk_create([issue(1)])

    assert "/change/" not in listed(admin_client)


def test_the_list_costs_the_same_queries_for_more_rows(admin_client: Client) -> None:
    def count_queries() -> int:
        with CaptureQueriesContext(connections["clickhouse"]) as queries:
            listed(admin_client)
        return len(queries)

    IngestionIssue.objects.bulk_create([issue(1)])
    few = count_queries()
    IngestionIssue.objects.bulk_create([issue(n) for n in range(2, 12)])

    assert count_queries() == few

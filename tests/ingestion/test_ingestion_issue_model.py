from ingestion.models import IngestionIssue
from tests.ingestion.clickhouse_ddl import ingest_issues_columns


def test_the_model_has_exactly_the_columns_init_sql_creates() -> None:
    """A column added to one but not the other would fail only at query time."""
    model_columns = {field.column for field in IngestionIssue._meta.concrete_fields}

    assert model_columns == set(ingest_issues_columns())


def test_the_model_agrees_with_init_sql_on_which_columns_are_nullable() -> None:
    model_nullable = {f.column: f.null for f in IngestionIssue._meta.concrete_fields}

    assert model_nullable == ingest_issues_columns()


def test_django_is_told_not_to_manage_the_table() -> None:
    """init.sql owns the table; a migration that touched it would clash with it."""
    assert IngestionIssue._meta.managed is False

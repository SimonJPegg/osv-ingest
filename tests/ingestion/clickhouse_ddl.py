"""Reads clickhouse/init.sql, so tests check the models against the real DDL."""

import re
from pathlib import Path


def ingest_issues_ddl() -> str:
    """The real CREATE TABLE for ingest_issues, without its trailing semicolon."""
    path = Path(__file__).parents[2] / "clickhouse" / "init.sql"
    text = re.sub(r"^\s*--.*$", "", path.read_text(), flags=re.MULTILINE)
    [ddl] = re.findall(r"CREATE TABLE IF NOT EXISTS ingest_issues.*?;", text, re.DOTALL)
    return ddl.rstrip(";")


def ingest_issues_columns() -> dict[str, bool]:
    """Each column name in the DDL, mapped to whether it is Nullable."""
    body = ingest_issues_ddl().split("ENGINE")[0]
    pairs = re.findall(r"^\s{4}(\w+) (.+?),?$", body, flags=re.MULTILINE)
    return {name: type_.startswith("Nullable(") for name, type_ in pairs}

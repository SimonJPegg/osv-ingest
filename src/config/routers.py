from typing import Any

from clickhouse_backend.models import ClickhouseModel
from django.db.models import Model


class ClickHouseRouter:
    """Keep ClickHouse models on the ClickHouse database and everything else off it."""

    alias = "clickhouse"

    def _is_clickhouse(self, model: type[Model]) -> bool:
        return issubclass(model, ClickhouseModel)

    def db_for_read(self, model: type[Model], **hints: Any) -> str | None:
        """Reads of a ClickhouseModel go to ClickHouse; others use the default."""
        return self.alias if self._is_clickhouse(model) else None

    def db_for_write(self, model: type[Model], **hints: Any) -> str | None:
        """Same rule for writes (none are expected: the models are read-only)."""
        return self.alias if self._is_clickhouse(model) else None

    def allow_migrate(
        self, db: str, app_label: str, model_name: str | None = None, **hints: Any
    ) -> bool | None:
        """Never migrate Postgres tables into ClickHouse, nor the reverse."""
        if db == self.alias:
            return False
        return None

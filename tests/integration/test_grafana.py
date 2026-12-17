"""Grafana on the running stack: datasources work and every panel query runs."""

import base64
import json
import os
import urllib.request
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

DASHBOARDS = Path(__file__).parents[2] / "observability" / "grafana" / "dashboards"


def grafana(path: str, body: dict[str, Any] | None = None) -> Any:
    """Call Grafana's API as the admin user; POST when a body is given."""
    host = f"localhost:{os.environ.get('GRAFANA_PORT', '3000')}"
    login = f"admin:{os.environ['GRAFANA_ADMIN_PASSWORD']}"
    request = urllib.request.Request(
        f"http://{host}{path}",
        data=json.dumps(body).encode() if body is not None else None,
        headers={
            "Authorization": "Basic " + base64.b64encode(login.encode()).decode(),
            "Content-Type": "application/json",
        },
    )
    # Fixed http scheme and our own host, so S310's file:// worry doesn't apply.
    with urllib.request.urlopen(request, timeout=60) as response:  # noqa: S310
        return json.load(response)


def panel_queries() -> list[tuple[str, dict[str, Any]]]:
    """Every query on every panel of every dashboard file, named for the report."""
    found = []
    for path in sorted(DASHBOARDS.glob("*.json")):
        for panel in json.loads(path.read_text())["panels"]:
            found.extend(
                (f"{path.stem}: {panel['title']}", target)
                for target in panel.get("targets", [])
            )
    return found


def test_the_three_dashboards_are_provisioned() -> None:
    found = {d["uid"] for d in grafana("/api/search?type=dash-db")}

    assert found == {"osv-pipeline", "osv-api", "osv-infra"}


@pytest.mark.parametrize("uid", ["prometheus", "clickhouse"])
def test_each_datasource_passes_its_health_check(uid: str) -> None:
    result = grafana(f"/api/datasources/uid/{uid}/health")

    assert result["status"] == "OK", result


@pytest.mark.parametrize(
    ("name", "target"), panel_queries(), ids=[n for n, _ in panel_queries()]
)
def test_every_panel_query_runs_without_error(
    name: str, target: dict[str, Any]
) -> None:
    query = {**target, "intervalMs": 15000, "maxDataPoints": 500}

    response = grafana(
        "/api/ds/query", {"queries": [query], "from": "now-1h", "to": "now"}
    )

    # An empty result is fine (a clean feed has no issues). An error is not.
    assert response["results"][target["refId"]].get("error") is None, name

# config

The Django project. The Celery app, the database router, the `/metrics` and `/healthz` views, and the read-only admin mixin the apps share.

## A /metrics scrape

Gunicorn runs the app as two worker processes, and each request goes to one of them. Each worker keeps its own copy of every counter in its own memory. A scrape of `/metrics` is just another request, so it would get whichever worker answered: one worker's request count, not the total. With `PROMETHEUS_MULTIPROC_DIR` set, each worker writes its counters to its own file in that directory, and the worker answering the scrape reads all the files and adds them up.

```mermaid
sequenceDiagram
    participant Prom as Prometheus
    participant V as metrics_view.metrics
    participant D as PROMETHEUS_MULTIPROC_DIR
    participant PG as Postgres

    Prom->>V: GET /metrics
    V->>D: MultiProcessCollector reads every worker's files
    D-->>V: request and OPA metrics, merged
    V->>PG: IngestRunCollector queries IngestRun
    PG-->>V: run counts and last success
    V-->>Prom: both, as one body
```

The run metrics are computed from the database on each scrape, so no worker owns them. With `PROMETHEUS_MULTIPROC_DIR` unset, as on the host and in most tests, the view reads the normal in-process registry instead. What the metrics mean is in [`observability`](../../observability/README.md).

## Worth knowing

- `DATABASES` has two entries, `default` (Postgres) and `clickhouse`. A database router is a class Django asks which database to use for a model. `routers.ClickHouseRouter` answers `clickhouse` for any `ClickhouseModel` and nothing for the rest, which leaves them on `default`.
- `config/__init__.py` imports the Celery app, so `@shared_task` functions in the apps bind to it when Django starts. `celery.py` reads every `CELERY_*` setting and finds tasks in each app. The task itself is in [`ingestion`](../ingestion/README.md).
- `admin_mixins.ReadOnlyAdminMixin` answers no to add, change and delete, even for a superuser. With no change permission Django shows the detail page read-only. It goes first in an admin's bases, so Python finds its methods before `ModelAdmin`'s.
- Migrations never run at web start. The one-shot `init` container in compose runs `migrate` and `ensure_topics`, and the rest wait for it.


# Agent notes

Pulls PyPI vulnerability data from osv.dev through Kafka into Postgres, and tests Rego policies against it. `README.md` has the overview, and each folder has its own README.

## Repository Layout

```
src/config/            Django project: settings (env vars only), celery, gunicorn, /metrics, /healthz,
                       ClickHouseRouter, ReadOnlyAdminMixin
src/osv_errors.py      The four error categories every deliberate error falls into
src/messaging/         Plain package shared by ingestion and stages: Kafka clients and topics, Avro,
                       publish (Outbound, send_and_flush), provisioning, message models
src/advisories/        Django app: Advisory and AdvisorySource, store_advisory (upsert), lookup API
src/ingestion/         Django app: fetches OSV into osv.raw.pypi. IngestRun, sync, locks, Celery task,
                       commands pypi_ingest and ensure_topics
src/stages/            Django app, no models: the processor and sink consumers, DLQ, issues, metrics,
                       commands pypi_process and postgres_sink
src/stages/processing/ Pure OSV processing: no Django, no I/O (by convention, nothing enforces it)
src/policies/          Django app: Policy model, OPA client, policy API, admin impact preview
schemas/<type>/vN.avsc Avro contracts for our Kafka messages
schemas/osv/<ver>/     Vendored OSV JSON Schemas. Replace from the upstream tag, never edit
clickhouse/init.sql    ClickHouse DDL (Kafka engine tables and views). Create-if-missing only
postgres/              Script that creates the exporter's monitoring role
observability/         Prometheus config and rules, Grafana provisioning and dashboards
kafka/                 README only
tests/                 Mirrors src/. tests/integration needs the compose stack
```

## General Guidance

This is a learning repository. Help the user to understand the code, not just to change it.

- Explain the why before the change. Work in small steps and stop to explain.
- Never commit.

Conventions in force:

- **Config** comes only from environment variables. `.env` holds host values, and `docker-compose.yml` overrides them for containers.
- **Errors.** Every deliberate error subclasses one of `RecordError` (dead-letter it), `InfrastructureError` (stop and restart, never dead-letter), `RequestError` (the caller's fault) or `StateError` (an operator must act). The message lives in the class's `__init__` (TRY003), and raise sites are `raise XError() from exc`. A new error must be listed in `tests/test_exception_hierarchy.py`.
- **Kafka collaborators** are injected as `ProducerLike` and `ConsumerLike` so tests use fakes. Real clients are built only in `ingestion/jobs.py` and `stages/jobs.py`.
- **Stage batches.** Consume a batch, route each message to an `Outbound`, call `send_and_flush` once, then commit synchronously only if every message was confirmed. Per-record failures go to `osv.dlq`. Infrastructure failures raise and the container restarts.
- **Schema findings are issues, never rejections.** A record the processor can't read at all is dead-lettered.
- **Processor `version`** (`stages/processing/ecosystems/<eco>.py`) is bumped whenever its output changes. The sink uses it to decide updated versus stale.
- **Schemas.** Producers never register schemas. `ensure_topics` (run by the `init` container) registers them and sets `BACKWARD_TRANSITIVE`. Add a new `vN.avsc` and keep the old ones.
- **Migrations** run once in the `init` container, never at web start.
- **Admin** classes for pipeline-owned data put `ReadOnlyAdminMixin` first in the bases.
- **Style.** loguru, type hints, a single-line why-docstring per function and class, functions around 10 lines, C901 at most 10, frozen Pydantic models instead of tuples or classes for records, and pinned dependencies. Prefer small pure functions.

## Building and Testing

Needs Docker with compose, and uv. Copy `.env.example` to `.env` and replace every `change-me`.

```bash
uv run --env-file .env ruff check . && uv run --env-file .env ruff format --check .
uv run --env-file .env pyrefly check
uv run --env-file .env pytest
docker compose up -d --build --wait      # starts the stack; the init container migrates and provisions
uv run --env-file .env python src/manage.py pypi_ingest   # bootstrap from OSV's export
```

`pypi_ingest --sync` runs an incremental sync. `--zip PATH` bootstraps from a local export. `docker compose down -v` wipes every volume.

## Tests

- Plain `pytest` needs no services. `addopts` deselects `-m integration`.
- `tests/conftest.py` marks every test that uses the database (`django_db` or a database fixture) as `integration`, so those need Postgres.
- `pytest -m integration` runs only the integration tests. Those in `tests/integration/` need the whole compose stack.
- Tests mirror `src/` and are isolated. There are no project-wide fixtures, only explicit helpers: `tests/messaging/fakes.py` (`FakeProducer`, `FakeConsumer`), `tests/stages/codecs.py`, `tests/policies/fake_opa.py` and `tests/policies/builders.py`. Import them explicitly.

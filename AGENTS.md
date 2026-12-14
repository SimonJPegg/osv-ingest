# Agent Notes - OSV Ingestion Project

Pair-programming learning project. The user is new to security, Django, Avro and modern Kafka (has 5-year-old Kafka knowledge). Discuss, then build in small chunks, and explain the why. Stop after each task: demo, concepts, suggested commit message (`<message>`, imperative, no issue IDs). Never commit for the user. Keep README.md (for the user) and this file current after every task. The plan is `plan.md`; follow it task by task.

## Goal

Ingest OSV feeds through Kafka. By the end of the week: hit an endpoint and have a pull blocked by a CVE or MAL record, with an explanation (record, source, severity). Priorities: ingestion, policy management, observability. The user starts a Senior SE role on Cloudsmith's Sentinel product (Django stack).

## Stack

- Django + DRF, Postgres, Kafka (KRaft, single node), Confluent Schema Registry, Avro via `confluent-kafka` + `fastavro`
- Later: Celery + Redis (Task 8), OPA/Rego, ClickHouse
- No ECS. Everything runs through docker compose.

## Layout

```
src/config/           # Django project; settings read env, fail loudly
src/ingestion/        # Django app: IngestRun, sources, publish, runs, provisioning, avro, kafka, commands
src/osv_pipeline/     # pure Python, no Django/I/O: message models (RawRecord)
schemas/<type>/vN.avsc  # Avro contract; copied to /app/schemas; settings.AVRO_SCHEMAS_DIR
tests/                # mirrors src/; tests/ is a package (pythonpath ".") so helpers import
tests/ingestion/fakes.py  # FakeProducer; import explicitly, no conftest fixtures
tests/integration/    # @integration marker, deselected by default; needs compose stack
```

## Conventions in force

- Config only via env vars. Host values in `.env`; compose overrides them for containers (`postgres:5432`, `kafka:9092`, `http://schema-registry:8081`).
- loguru, type hints, single-line why-docstrings, functions ~10 lines, C901 ≤ 10.
- **Exceptions carry their message in `__init__`** (ruff TRY003 proper); raise sites are `raise XError() from exc`. For Django's `CommandError`, pass `str(exc)`.
- Kafka collaborators are injected as Protocols (`ProducerLike`) so tests use fakes.
- Producers never register schemas (`auto.register.schemas: False`); `ensure_topics` registers and sets `BACKWARD_TRANSITIVE`. New schema versions: add a new `vN.avsc`, keep old ones, every new field has a default, strings not enums.
- Per-file ruff ignores: `settings.py` E501, `manage.py` TRY003, `**/models.py` RUF012 (Django Meta lists).
- Bounded pins: next minor for Django-family and 0.x, next major otherwise.
- Migrations: `docker compose run --rm web python manage.py migrate`, never at container start.

## Decisions (Task 1)

- Raw envelope keys by zip filename stem (verified == `id` for all 27,280 PyPI entries), so unparseable payloads still flow. `modified` is best-effort and nullable; judging records is the processor's job.
- Added `ingest_run_id` (nullable, default null) to the raw envelope beyond the plan, so Task 4 issues can point back to the publishing run.
- `IngestRun` has `source` and `error` fields; baseline = a succeeded run with a non-null `cursor_after`.
- Max record sizes: PyPI 76 KB, Maven 49 KB, Debian 68 KB. Kafka's 1 MB default is fine.
- `confluent-kafka` 2.16.2 has cp314 manylinux wheels, so no C build.
- Images: `apache/kafka:4.3.2`, `confluentinc/cp-schema-registry:8.3.3`.

## Gotchas

- Postgres is on host port 5432. An unrelated Postgres once held that port and Django silently connected to it (password auth failed). If 5432 is taken again, compose fails to bind: check `ss -ltnp '( sport = :5432 )'` before pointing `.env` elsewhere.
- Don't pipe commands whose exit code matters into `grep`/`tail`: the pipe hides it (bit us with `startapp` and `pypi_ingest`).
- `cp-schema-registry` has no curl/wget. Its healthcheck uses bash `/dev/tcp`.
- `kafka-avro-console-consumer` logs to stdout; filter for the message line. Use `--formatter-property`, since `--property` is deprecated.
- Schema IDs are global and never reused; integration tests consume IDs under throwaway subjects.
- `startapp` must run from `src/` with no pre-existing directory, because an empty `src/ingestion` counts as a namespace package and conflicts.

## Status

Done: Task 1. Kafka and registry in compose, `ensure_topics`, `pypi_ingest --zip`, `IngestRun`. 27,280 records on `osv.raw.pypi`, cursor `2026-12-14 06:00:14.575075+00`. 40 unit + 3 integration tests green.

Next: Task 2, the PyPI processor service to `osv.processed` (processed schema v1).

Open items / gaps: no per-record history; GRADLE/DTSA ranks unconfirmed; `ensure_topics` doesn't reconcile existing topic config; killed runs stay `running`; admin unstyled until whitenoise (Task 4); `django-celery-beat` unused (decide in Task 8).

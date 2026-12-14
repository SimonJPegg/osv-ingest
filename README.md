# OSV Ingestion Project

Ingests vulnerability data from [osv.dev](https://osv.dev) and gates package pulls on security policy. A learning project, built in small steps.

## Goals

1. **Ingestion**: pull vulnerability feeds from osv.dev
2. **Policy management**: define and enforce policy in Rego (OPA)
3. **Observability**: see what ingestion and policy decisions are doing

## Running it

```bash
cp .env.example .env            # then put real random values in the two secrets
docker compose up -d --wait     # builds and starts web + postgres
docker compose run --rm web python manage.py migrate   # one-off, like an ECS task
curl localhost:8000/healthz
```

Checks, run on the host through uv (Django doesn't read `.env` itself, so `--env-file` loads it first):

```bash
uv run --env-file .env ruff check . && uv run --env-file .env ruff format --check .
uv run --env-file .env pyrefly check
uv run --env-file .env pytest
```

Postgres is on host port **5433**, not 5432, because 5432 was already taken on this machine. Inside the compose network `web` reaches it as `postgres:5432`; compose overrides the host and port for that.

After changing code, rebuild with `docker compose up -d --build web`.

## What's here

| Path | What it is |
|---|---|
| `src/manage.py` | Django's command-line entry point (`migrate`, `startapp`, ...) |
| `src/config/` | The Django *project*: settings, root URLs, health view |
| `tests/` | pytest-django tests, mirroring `src/` |
| `Dockerfile` | Multi-stage build; gunicorn as a non-root user |
| `docker-compose.yml` | `web` and `postgres` |
| `.env.example` | Template for the env vars `settings.py` reads |
| `pyproject.toml` | Dependencies plus ruff, pyrefly and pytest config |

## Concepts so far

- **Project vs app.** A Django *project* is the configuration (`config/`). An *app* is a unit of functionality (models, views, tasks) that you plug into `INSTALLED_APPS`. The OSV ingestion code will be an app.
- **Migrations.** Models describe tables in Python. `migrate` applies the schema changes to the database. The first run created Django's built-in tables (users, sessions, admin).
- **Containers and ECS.** The image holds code and dependencies only. Config arrives as env vars, and migrations run as a separate one-off task, never at container start.
- **Config from the environment.** `settings.py` reads secrets and connection details from env vars, so none are committed.

## Status

- [x] Django + Postgres running, migrations applied
- [x] Django in a container; ruff, pyrefly, pytest-django configured
- [ ] OSV ingestion app (models, fetch, parse)
- [ ] Celery + Redis for background work
- [ ] Policy (OPA/Rego), Kafka, ClickHouse

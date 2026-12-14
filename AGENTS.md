# Agent Notes - OSV Ingestion Project

Pair-programming learning project. The user is new to security and to Django. Discuss, then build in small chunks, and explain the why. Keep README.md (for the user) and this file current as we go.

## Goal

Ingest vulnerability feeds from osv.dev. Users pull packages through our API, but security scanning and vulnerability detection happen first. Actual package pulling is secondary. Priorities: ingestion, policy management, observability.

The user starts a Senior SE role on Cloudsmith's Sentinel product (package security/policy), whose stack is Django. The aim is a minimal working understanding of that domain.

## Stack

- Django (not FastAPI; matches the target role) + DRF
- Postgres (primary store), run via docker compose
- Celery + Redis (background work), not yet wired
- Kafka, ClickHouse, OPA/Rego: later

## Layout

```
src/manage.py
src/config/        # Django project: settings.py, urls.py, wsgi/asgi
Dockerfile         # uv multi-stage, gunicorn
docker-compose.yml # web + postgres
tests/             # pytest-django, mirrors src/
.env.example       # .env is gitignored; run with `uv run --env-file .env`
```

`web` (gunicorn, non-root) and `postgres` both run in compose. Not a buildable package: no `[build-system]` in pyproject. Checks run on the host via `uv run --env-file .env ...`.

## Conventions in force

- Config only via env vars (`os.environ[...]`, fail loudly if missing). No secrets in source.
- loguru for logging, never `print`. Type hints everywhere. Vanilla-arg exceptions (TRY003).
- No N+1 queries. Thin views, logic in services/managers.
- ruff (C901, TRY, S, DJ), pyrefly (+django-stubs) and pytest-django are configured in pyproject. All must pass before a commit.
- Per-file ruff ignores exist only for Django-generated `settings.py` (E501) and `manage.py` (TRY003).
- Migrations never run at container start (ECS: one-off task). Locally: `docker compose run --rm web python manage.py migrate`.

## Gotchas

- Host port 5432 is already used by another Postgres on this machine. Ours is on **5433**.
- Don't pipe `docker compose up` into `tail`: it hides the exit code, and Django then connects to whatever else is on the port.

## Status

Done: Django + Postgres in compose, migrations applied, `/healthz`, ruff/pyrefly/pytest green.

Next: OSV ingestion app. Discuss the OSV data model first (what an advisory, affected range, and ecosystem are), then design models, then fetch/parse.

Open items: nothing committed yet. Static files: the admin will be unstyled under gunicorn (no whitenoise/STATIC_ROOT); decide when we want the admin UI. Settings are a single file; split only if it earns it.

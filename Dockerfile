FROM python:3.14-slim AS builder
COPY --from=ghcr.io/astral-sh/uv:0.12 /uv /usr/local/bin/uv
WORKDIR /app
# Deps first, alone: this layer is cached until pyproject.toml or uv.lock change,
# so code edits don't trigger a reinstall.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

FROM python:3.14-slim
# PYTHONUNBUFFERED: logs reach `docker compose logs` immediately, not on flush.
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
WORKDIR /app/src
RUN useradd --system --no-create-home app
COPY --from=builder /app/.venv /app/.venv
COPY src/ /app/src/
# collectstatic imports settings, which refuses to start without these. The values
# exist only for this one command: they are not ENV, so they never reach the image.
RUN DJANGO_SECRET_KEY=build-only POSTGRES_DB=build POSTGRES_USER=build \
    POSTGRES_PASSWORD=build KAFKA_BOOTSTRAP_SERVERS=build SCHEMA_REGISTRY_URL=build \
    CLICKHOUSE_USER=build CLICKHOUSE_PASSWORD=build OPA_URL=build CELERY_BROKER_URL=build \
    python manage.py collectstatic --noinput
# The Avro contract; settings.AVRO_SCHEMAS_DIR points here.
COPY schemas/ /app/schemas/
USER app
EXPOSE 8000
# Migrations are deliberately not run here: they run once, as
# `docker compose run --rm web python manage.py migrate`, or every starting
# container would race to migrate.
CMD ["gunicorn", "config.wsgi:application", "--bind", "0.0.0.0:8000", "--workers", "2", "--access-logfile", "-"]

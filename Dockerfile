FROM python:3.14-slim AS builder
COPY --from=ghcr.io/astral-sh/uv:0.12 /uv /usr/local/bin/uv
WORKDIR /app
# Deps first, alone: this layer is cached until pyproject.toml or uv.lock change,
# so code edits don't trigger a reinstall.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

FROM python:3.14-slim
# PYTHONUNBUFFERED: logs reach CloudWatch/docker logs immediately, not on flush.
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
WORKDIR /app/src
# Unprivileged user: a compromised process shouldn't be root in the container.
RUN useradd --system --no-create-home app
COPY --from=builder /app/.venv /app/.venv
COPY src/ /app/src/
USER app
EXPOSE 8000
# Migrations are deliberately not run here. On ECS they run as a one-off task
# before rollout; otherwise every starting container races to migrate.
CMD ["gunicorn", "config.wsgi:application", "--bind", "0.0.0.0:8000", "--workers", "2", "--access-logfile", "-"]

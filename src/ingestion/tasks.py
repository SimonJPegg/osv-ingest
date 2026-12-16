"""Celery tasks: the same jobs the commands run, started by the scheduler."""

from celery import shared_task
from loguru import logger

from ingestion.jobs import run_sync_job
from ingestion.locks import ecosystem_lock


@shared_task(name="ingestion.tasks.sync_ecosystem")
def sync_ecosystem_task(ecosystem: str) -> int | None:
    """Sync one ecosystem; skip, quietly, if a previous sync is still running."""
    with ecosystem_lock(ecosystem) as acquired:
        if not acquired:
            logger.warning("sync of {} skipped: one is already running", ecosystem)
            return None
        # Failures propagate: Celery logs them, and the run row already says why.
        return run_sync_job(ecosystem).pk

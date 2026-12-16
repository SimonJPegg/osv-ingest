"""One ingest at a time per ecosystem, enforced by Postgres, not by hope."""

import zlib
from collections.abc import Generator
from contextlib import contextmanager

from django.db import connection


def lock_key(ecosystem: str) -> int:
    """A stable number for this ecosystem; Postgres advisory locks are keyed by int."""
    return zlib.crc32(f"ingest:{ecosystem}".encode())


@contextmanager
def ecosystem_lock(ecosystem: str) -> Generator[bool]:
    """Try to take the ecosystem's lock; yields whether we got it, releases on exit."""
    # A session-level lock: Postgres frees it if this process dies, so it can't stick.
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_try_advisory_lock(%s)", [lock_key(ecosystem)])
        acquired = bool(cursor.fetchone()[0])
    try:
        yield acquired
    finally:
        if acquired:
            with connection.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_unlock(%s)", [lock_key(ecosystem)])

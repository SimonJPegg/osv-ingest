from collections.abc import Generator
from contextlib import contextmanager

from django.conf import settings

from policies.opa import OpaClient, build_opa_client


@contextmanager
def opa_session() -> Generator[OpaClient]:
    """Give callers an OpaClient from settings and close its connection afterwards."""
    http = build_opa_client(settings.OPA_URL, settings.OPA_TIMEOUT_SECONDS)
    try:
        yield OpaClient(http=http)
    finally:
        http.close()

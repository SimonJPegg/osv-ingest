"""Turn the domain's exceptions into the HTTP answers the policy routes give."""

from collections.abc import Generator
from contextlib import contextmanager

from loguru import logger
from rest_framework.exceptions import APIException, NotFound, ParseError

from advisories.exceptions import (
    InvalidVersionError,
    MalformedAffectedError,
    RecordNotFoundError,
)
from advisories.views import UnreadableRecordError
from policies.exceptions import (
    OpaUnavailableError,
    PolicyBrokenError,
    PolicyFailedError,
)


class PolicyEngineUnavailableError(APIException):
    """OPA can't be reached, so there is no verdict, and never an allow."""

    status_code = 503
    default_detail = "the policy engine is unavailable"
    default_code = "policy_engine_unavailable"


class PolicyMisconfiguredError(APIException):
    """An enabled policy is broken. The detail names it and leaves out Rego text."""

    status_code = 500
    default_code = "policy_misconfigured"


@contextmanager
def translated_errors(subject: str) -> Generator[None]:
    """Run a check; map each known failure to a status instead of a bare 500."""
    try:
        yield
    except InvalidVersionError as exc:
        raise ParseError(str(exc)) from exc
    except RecordNotFoundError as exc:
        raise NotFound(str(exc)) from exc
    except MalformedAffectedError as exc:
        # A security check must not answer "clear" when a record couldn't be read.
        logger.error("unreadable stored record while checking {}: {}", subject, exc)
        raise UnreadableRecordError() from exc
    except OpaUnavailableError as exc:
        logger.error("OPA unavailable while checking {}", subject)
        raise PolicyEngineUnavailableError() from exc
    except (PolicyBrokenError, PolicyFailedError) as exc:
        logger.error("policy problem while checking {}: {}", subject, exc)
        raise PolicyMisconfiguredError(str(exc)) from exc

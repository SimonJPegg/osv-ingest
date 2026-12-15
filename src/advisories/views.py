from loguru import logger
from rest_framework.decorators import api_view
from rest_framework.exceptions import APIException, NotFound, ParseError
from rest_framework.request import Request
from rest_framework.response import Response

from advisories.affected import normalise_name
from advisories.exceptions import (
    InvalidVersionError,
    MalformedAffectedError,
    RecordNotFoundError,
)
from advisories.packages import pypi_vulnerabilities
from advisories.records import lookup_id
from advisories.serializers import IdLookupSerializer, PackageAdvisoriesSerializer


class UnreadableRecordError(APIException):
    """A stored record can't be read, so we can't say a package is clear."""

    status_code = 500
    default_detail = "a stored record could not be read"
    default_code = "unreadable_record"


@api_view(["GET"])
def advisory_detail(request: Request, osv_id: str) -> Response:
    """Which records go by this ID, and which packages do they affect."""
    try:
        lookup = lookup_id(osv_id)
    except RecordNotFoundError as exc:
        raise NotFound(str(exc)) from exc
    except MalformedAffectedError as exc:
        raise _unreadable(osv_id, exc) from exc
    return Response(IdLookupSerializer(lookup).data)


@api_view(["GET"])
def package_advisories(request: Request, name: str, version: str) -> Response:
    """Which vulnerabilities affect this PyPI package version, primary record first."""
    subject = f"{name} {version}"
    try:
        groups = pypi_vulnerabilities(name, version)
    except InvalidVersionError as exc:
        raise ParseError(str(exc)) from exc
    except MalformedAffectedError as exc:
        raise _unreadable(subject, exc) from exc
    body = {
        "package": {
            "ecosystem": "PyPI",
            "name": normalise_name(name),
            "version": version,
        },
        "vulnerabilities": groups,
    }
    return Response(PackageAdvisoriesSerializer(body).data)


def _unreadable(subject: str, exc: Exception) -> UnreadableRecordError:
    """Log which request hit the bad record, then give the caller a plain 500."""
    # A security check must not answer "clear" when a record couldn't be read.
    logger.error("unreadable stored record while answering {}: {}", subject, exc)
    return UnreadableRecordError()

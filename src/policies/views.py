from typing import Any

from rest_framework.decorators import api_view
from rest_framework.request import Request
from rest_framework.response import Response

from advisories.records import lookup_groups
from policies.api_errors import translated_errors
from policies.batch import BatchError, PackageRequest, check_batch, check_one
from policies.clients import opa_session
from policies.evaluation import PackageVerdict, check_advisory, prepare
from policies.serializers import (
    AdvisoryVerdictSerializer,
    BatchErrorSerializer,
    BatchRequestSerializer,
    BatchSummarySerializer,
    PackageVerdictSerializer,
)


@api_view(["GET"])
def package_policy(request: Request, name: str, version: str) -> Response:
    """A dry run: would this PyPI package version be blocked, and by which policy."""
    asked = PackageRequest(ecosystem="PyPI", name=name, version=version)
    with translated_errors(f"{name} {version}"), opa_session() as client:
        verdict = check_one(client, prepare(client), asked)
    return Response(PackageVerdictSerializer(verdict).data)


@api_view(["POST"])
def packages_policy(request: Request) -> Response:
    """The same dry run for a list of packages, with a summary."""
    body = BatchRequestSerializer(data=request.data)
    body.is_valid(raise_exception=True)
    asked = [PackageRequest(**item) for item in body.validated_data["packages"]]
    with translated_errors("batch"), opa_session() as client:
        result = check_batch(client, prepare(client), asked)
    return Response(
        {
            "results": [_result(item) for item in result.results],
            "summary": BatchSummarySerializer(result.summary).data,
        }
    )


def _result(item: PackageVerdict | BatchError) -> Any:
    """Serialize one batch entry: a verdict, or an error entry."""
    if isinstance(item, BatchError):
        return BatchErrorSerializer(item).data
    return PackageVerdictSerializer(item).data


@api_view(["GET"])
def advisory_policy(request: Request, osv_id: str) -> Response:
    """Which policies fire on the vulnerabilities behind this advisory ID."""
    with translated_errors(osv_id):
        groups = lookup_groups(osv_id)
        with opa_session() as client:
            verdict = check_advisory(client, prepare(client), osv_id, groups)
    return Response(AdvisoryVerdictSerializer(verdict).data)

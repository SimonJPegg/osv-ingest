from django.http import HttpRequest, JsonResponse


def healthz(request: HttpRequest) -> JsonResponse:
    """Give container healthchecks a liveness probe that touches no dependencies."""
    return JsonResponse({"status": "ok"})

from django.http import HttpRequest, JsonResponse


def healthz(request: HttpRequest) -> JsonResponse:
    """Give ECS and load balancers a liveness probe that touches no dependencies."""
    return JsonResponse({"status": "ok"})

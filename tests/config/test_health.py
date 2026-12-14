from django.test import Client
from django.urls import reverse


def test_healthz_reports_ok_without_touching_the_database() -> None:
    """Liveness must answer 200 even when no database is available."""
    response = Client().get(reverse("healthz"))

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}

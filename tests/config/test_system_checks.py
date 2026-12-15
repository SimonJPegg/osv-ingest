import pytest
from django.core.management import call_command


@pytest.mark.django_db
def test_django_system_checks_pass() -> None:
    """pytest skips the checks that stop manage.py migrate, so run them here."""
    call_command("check", databases=["default"])

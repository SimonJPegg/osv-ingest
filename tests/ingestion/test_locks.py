import pytest
from django.db import connection
from django.db.backends.base.base import BaseDatabaseWrapper

from ingestion.locks import ecosystem_lock, lock_key


def hold_on_other_session(ecosystem: str) -> tuple[BaseDatabaseWrapper, bool]:
    """Take the lock on a separate session; returns the session and whether it won."""
    other = connection.copy()
    with other.cursor() as cursor:
        cursor.execute("SELECT pg_try_advisory_lock(%s)", [lock_key(ecosystem)])
        return other, bool(cursor.fetchone()[0])


@pytest.mark.django_db
def test_the_lock_is_taken_and_released() -> None:
    with ecosystem_lock("PyPI") as first:
        assert first is True

    with ecosystem_lock("PyPI") as again:
        assert again is True


@pytest.mark.django_db
def test_a_second_session_cannot_take_a_held_lock() -> None:
    with ecosystem_lock("PyPI") as mine:
        other, won = hold_on_other_session("PyPI")
        other.close()

    assert (mine, won) == (True, False)


@pytest.mark.django_db
def test_we_cannot_take_a_lock_another_session_holds() -> None:
    other, won = hold_on_other_session("PyPI")
    try:
        with ecosystem_lock("PyPI") as mine:
            pass
    finally:
        other.close()

    assert (won, mine) == (True, False)


@pytest.mark.django_db
def test_a_lock_is_free_again_once_the_other_session_ends() -> None:
    other, _ = hold_on_other_session("PyPI")
    other.close()

    with ecosystem_lock("PyPI") as mine:
        assert mine is True


@pytest.mark.django_db
def test_ecosystems_are_locked_independently() -> None:
    other, won = hold_on_other_session("Maven")
    try:
        with ecosystem_lock("PyPI") as mine:
            pass
    finally:
        other.close()

    assert (won, mine) == (True, True)


@pytest.mark.django_db
def test_the_lock_is_released_when_the_work_fails() -> None:
    with pytest.raises(RuntimeError), ecosystem_lock("PyPI"):
        raise RuntimeError

    other, won = hold_on_other_session("PyPI")
    other.close()
    assert won is True


@pytest.mark.django_db
def test_a_lock_we_never_got_is_not_released_from_under_its_owner() -> None:
    other, _ = hold_on_other_session("PyPI")
    try:
        with ecosystem_lock("PyPI"):
            pass
        again, still_ours = hold_on_other_session("PyPI")
        again.close()
    finally:
        other.close()

    # `other` still holds it after our failed attempt, so a third session lost.
    assert still_ours is False

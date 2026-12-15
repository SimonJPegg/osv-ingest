import signal
from collections.abc import Iterator

import pytest

from ingestion.shutdown import stop_on_signals


@pytest.fixture
def restore_signal_handlers() -> Iterator[None]:
    """Put pytest's own handlers back, so Ctrl-C still works after the test."""
    saved = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
    yield
    for sig, handler in saved.items():
        signal.signal(sig, handler)


@pytest.mark.usefixtures("restore_signal_handlers")
@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT], ids=["term", "int"])
def test_a_signal_sets_the_stop_flag_instead_of_killing(sig: signal.Signals) -> None:
    """docker stop (SIGTERM) and Ctrl-C (SIGINT) both mean finish, then exit."""
    should_stop = stop_on_signals()
    assert not should_stop()

    signal.raise_signal(sig)

    assert should_stop()

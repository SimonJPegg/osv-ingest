"""Gunicorn settings: let two workers share one set of Prometheus metrics."""

import os
import shutil
from pathlib import Path

from gunicorn.arbiter import Arbiter
from gunicorn.workers.base import Worker

# Must be set before prometheus_client is imported, because it picks its storage then
# and workers inherit the master's choice when they fork.
os.environ.setdefault("PROMETHEUS_MULTIPROC_DIR", "/tmp/prometheus-multiproc")  # noqa: S108

from prometheus_client import multiprocess

bind = "0.0.0.0:8000"
workers = 2
accesslog = "-"
# gunicorn 27 opens a control socket under $HOME, and the app user has no home, so
# it logs a permission error at every start. Nothing here uses the socket.
control_socket_disable = True


def on_starting(server: Arbiter) -> None:
    """Empty the metrics directory, so a restart doesn't resurrect old counts."""
    directory = Path(os.environ["PROMETHEUS_MULTIPROC_DIR"])
    shutil.rmtree(directory, ignore_errors=True)
    directory.mkdir(parents=True)


def child_exit(server: Arbiter, worker: Worker) -> None:
    """Tell prometheus_client a worker died, so its live gauges stop being reported."""
    multiprocess.mark_process_dead(worker.pid)

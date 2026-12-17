"""Prometheus metrics for the policy engine."""

from prometheus_client import Histogram

# Module level because Prometheus refuses a second metric of the same name, and each
# import of this module happens once.
OPA_REQUEST_SECONDS = Histogram(
    "osv_opa_request_seconds",
    "Time spent in one call to OPA, including failures.",
    ["operation"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)

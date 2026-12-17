# Each message lives in its class (ruff TRY003), so an error reads the same
# everywhere it is raised and raise sites stay `raise SomeError() from exc`.

from osv_errors import InfrastructureError, RecordError, StateError


class BaselineExistsError(StateError):
    """A local-zip bootstrap was asked for an ecosystem that already has a baseline."""

    def __init__(self) -> None:
        super().__init__(
            "refusing to bootstrap from a zip: ecosystem already has a baseline"
        )


class NoBaselineError(StateError):
    """A sync was asked for an ecosystem that has never been bootstrapped."""

    def __init__(self) -> None:
        super().__init__("no baseline: bootstrap the ecosystem before syncing")


class FeedUnavailableError(InfrastructureError):
    """OSV's change feed couldn't be read, so there is nothing safe to sync from."""

    def __init__(self) -> None:
        super().__init__("the OSV change feed could not be read")


class RecordFetchError(RecordError):
    """One record couldn't be fetched; the sync carries on and holds its cursor back."""

    def __init__(self, osv_id: str, reason: str) -> None:
        super().__init__(f"could not fetch {osv_id}: {reason}")
        self.osv_id = osv_id
        self.reason = reason


class ExportDownloadError(InfrastructureError):
    """The ecosystem's export zip couldn't be downloaded completely."""

    def __init__(self) -> None:
        super().__init__("the OSV export could not be downloaded completely")


class IngestAlreadyRunningError(StateError):
    """Another ingest holds this ecosystem's lock, so this one must not start."""

    def __init__(self, ecosystem: str) -> None:
        super().__init__(f"another ingest for {ecosystem} is already running")
        self.ecosystem = ecosystem

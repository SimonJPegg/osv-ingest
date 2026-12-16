"""OSV's public bucket over HTTP: the change feed, single records and the export zip."""

from collections.abc import Iterator
from pathlib import Path
from urllib.parse import quote

import httpx
from pydantic import BaseModel, ConfigDict

from ingestion.exceptions import (
    ExportDownloadError,
    FeedUnavailableError,
    RecordFetchError,
)


def build_osv_http(base_url: str, timeout_seconds: float) -> httpx.Client:
    """An HTTP client with explicit timeouts, so a stalled download can't hang a run."""
    timeout = httpx.Timeout(timeout_seconds, connect=10.0)
    return httpx.Client(base_url=base_url, timeout=timeout)


class OsvSource(BaseModel):
    """The few OSV bucket reads we make, so nothing else knows its URLs or errors."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    http: httpx.Client

    def _path(self, ecosystem: str, name: str) -> str:
        """A bucket path with each part escaped; IDs come off the network."""
        return f"/{quote(ecosystem, safe='')}/{quote(name, safe='')}"

    def _url(self, path: str) -> str:
        """The full URL a request for this path would use, base path included."""
        return str(self.http.build_request("GET", path).url)

    def feed_url(self, ecosystem: str) -> str:
        """Where the change feed lives, for the run's `source` field."""
        return self._url(self._path(ecosystem, "modified_id.csv"))

    def export_url(self, ecosystem: str) -> str:
        """Where the full export zip lives."""
        return self._url(self._path(ecosystem, "all.zip"))

    def record_url(self, ecosystem: str, osv_id: str) -> str:
        """Where one record lives."""
        return self._url(self._path(ecosystem, f"{osv_id}.json"))

    def feed_lines(self, ecosystem: str) -> Iterator[str]:
        """Stream the change feed lazily, so a sync reads only what it needs."""
        try:
            with self.http.stream("GET", self._path(ecosystem, "modified_id.csv")) as r:
                r.raise_for_status()
                yield from r.iter_lines()
        except httpx.HTTPError as exc:
            raise FeedUnavailableError() from exc

    def fetch_record(self, ecosystem: str, osv_id: str) -> str:
        """One record's JSON text; any failure names the record and the reason."""
        try:
            response = self.http.get(self._path(ecosystem, f"{osv_id}.json"))
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            reason = f"HTTP {exc.response.status_code}"
            raise RecordFetchError(osv_id, reason) from exc
        except httpx.HTTPError as exc:
            raise RecordFetchError(osv_id, type(exc).__name__) from exc
        # OSV is UTF-8; replace bad bytes so one record can't fail the run.
        return response.content.decode("utf-8", errors="replace")

    def download_export(self, ecosystem: str, destination: Path) -> None:
        """Stream the export zip to disk; a short download is an error, not a file."""
        try:
            with self.http.stream("GET", self._path(ecosystem, "all.zip")) as r:
                r.raise_for_status()
                expected = r.headers.get("content-length")
                written = _write(r, destination)
        except httpx.HTTPError as exc:
            raise ExportDownloadError() from exc
        if expected is not None and written != int(expected):
            raise ExportDownloadError()


def _write(response: httpx.Response, destination: Path) -> int:
    """Copy a streamed body to a file and return how many bytes arrived."""
    written = 0
    with destination.open("wb") as handle:
        for chunk in response.iter_bytes():
            handle.write(chunk)
            written += len(chunk)
    return written

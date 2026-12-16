from collections.abc import Callable
from pathlib import Path

import httpx
import pytest

from ingestion.exceptions import (
    ExportDownloadError,
    FeedUnavailableError,
    RecordFetchError,
)
from ingestion.osv_source import OsvSource


def source_for(handler: Callable[[httpx.Request], httpx.Response]) -> OsvSource:
    """An OsvSource whose HTTP layer is a function, so no network is needed."""
    http = httpx.Client(
        base_url="https://osv.test", transport=httpx.MockTransport(handler)
    )
    return OsvSource(http=http)


def refuse(request: httpx.Request) -> httpx.Response:
    """Fail the way an unreachable host does."""
    raise httpx.ConnectError("refused", request=request)


def time_out(request: httpx.Request) -> httpx.Response:
    """Fail the way a stalled server does."""
    raise httpx.ReadTimeout("slow", request=request)


def test_the_feed_is_read_line_by_line() -> None:
    body = "2026-12-16T05:00:00Z,B\n2026-12-16T04:00:00Z,A\n"
    osv = source_for(lambda r: httpx.Response(200, text=body))

    assert list(osv.feed_lines("PyPI")) == [
        "2026-12-16T05:00:00Z,B",
        "2026-12-16T04:00:00Z,A",
    ]


def test_the_feed_urls_are_in_the_bucket_layout() -> None:
    osv = source_for(lambda r: httpx.Response(200))

    assert osv.feed_url("PyPI") == "https://osv.test/PyPI/modified_id.csv"
    assert osv.export_url("PyPI") == "https://osv.test/PyPI/all.zip"
    assert osv.record_url("PyPI", "GHSA-1") == "https://osv.test/PyPI/GHSA-1.json"


@pytest.mark.parametrize("handler", [lambda r: httpx.Response(500), refuse, time_out])
def test_a_feed_that_cannot_be_read_is_one_specific_error(
    handler: Callable[[httpx.Request], httpx.Response],
) -> None:
    with pytest.raises(FeedUnavailableError):
        list(source_for(handler).feed_lines("PyPI"))


def test_a_record_is_fetched_by_its_id() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, content=b'{"id": "GHSA-1"}')

    text = source_for(handler).fetch_record("PyPI", "GHSA-1")

    assert text == '{"id": "GHSA-1"}'
    assert seen == ["/PyPI/GHSA-1.json"]


def test_an_id_is_escaped_before_it_reaches_the_url() -> None:
    """IDs come off the network, so a slash must not walk the path."""
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.raw_path.decode())
        return httpx.Response(404)

    with pytest.raises(RecordFetchError):
        source_for(handler).fetch_record("PyPI", "../secret")

    assert seen == ["/PyPI/..%2Fsecret.json"]


@pytest.mark.parametrize(
    ("handler", "reason"),
    [
        (lambda r: httpx.Response(404), "HTTP 404"),
        (lambda r: httpx.Response(503), "HTTP 503"),
        (refuse, "ConnectError"),
        (time_out, "ReadTimeout"),
    ],
)
def test_a_record_that_cannot_be_fetched_names_itself_and_why(
    handler: Callable[[httpx.Request], httpx.Response], reason: str
) -> None:
    with pytest.raises(RecordFetchError) as caught:
        source_for(handler).fetch_record("PyPI", "GHSA-1")

    assert (caught.value.osv_id, caught.value.reason) == ("GHSA-1", reason)


def test_bytes_that_are_not_utf8_are_replaced_not_fatal() -> None:
    osv = source_for(lambda r: httpx.Response(200, content=b'{"a": "\xff"}'))

    assert osv.fetch_record("PyPI", "X-1") == '{"a": "\ufffd"}'


def test_the_export_is_written_to_disk(tmp_path: Path) -> None:
    osv = source_for(lambda r: httpx.Response(200, content=b"zipbytes"))

    osv.download_export("PyPI", tmp_path / "all.zip")

    assert (tmp_path / "all.zip").read_bytes() == b"zipbytes"


def test_a_short_download_is_an_error(tmp_path: Path) -> None:
    """Content-Length says 100 and 8 arrive: don't hand back half a zip."""
    osv = source_for(
        lambda r: httpx.Response(
            200, content=b"zipbytes", headers={"content-length": "100"}
        )
    )

    with pytest.raises(ExportDownloadError):
        osv.download_export("PyPI", tmp_path / "all.zip")


@pytest.mark.parametrize("handler", [lambda r: httpx.Response(500), refuse, time_out])
def test_an_export_that_cannot_be_downloaded_is_one_specific_error(
    handler: Callable[[httpx.Request], httpx.Response], tmp_path: Path
) -> None:
    with pytest.raises(ExportDownloadError):
        source_for(handler).download_export("PyPI", tmp_path / "all.zip")

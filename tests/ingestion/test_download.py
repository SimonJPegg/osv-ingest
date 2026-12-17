import io
import zipfile
from collections.abc import Callable
from datetime import UTC, datetime

import httpx
import pytest

from ingestion.exceptions import BaselineExistsError, ExportDownloadError
from ingestion.models import IngestRun
from ingestion.osv_source import OsvSource
from ingestion.runs import ingest_download
from tests.messaging.fakes import FakeProducer

pytestmark = pytest.mark.django_db


def export_bytes() -> bytes:
    """A tiny export zip, like OSV's all.zip."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(
            "A-1.json", '{"id": "A-1", "modified": "2024-01-01T00:00:00Z"}'
        )
        archive.writestr(
            "B-2.json", '{"id": "B-2", "modified": "2026-06-01T00:00:00Z"}'
        )
    return buffer.getvalue()


def download(
    handler: Callable[[httpx.Request], httpx.Response],
    producer: FakeProducer | None = None,
) -> IngestRun:
    """Run a download bootstrap against a fake bucket."""
    http = httpx.Client(
        base_url="https://osv.test", transport=httpx.MockTransport(handler)
    )
    return ingest_download(
        ecosystem="PyPI",
        osv=OsvSource(http=http),
        producer=producer or FakeProducer(),
        serialise=lambda r: r.payload.encode(),
    )


def serve(content: bytes) -> Callable[[httpx.Request], httpx.Response]:
    """A bucket that serves these bytes as the export."""
    return lambda request: httpx.Response(200, content=content)


def time_out(request: httpx.Request) -> httpx.Response:
    """Fail the way a stalled server does."""
    raise httpx.ReadTimeout("slow", request=request)


def test_a_download_publishes_every_record_and_sets_the_cursor() -> None:
    producer = FakeProducer()

    run = download(serve(export_bytes()), producer)

    assert (run.mode, run.status, run.fetched, run.published) == (
        "bulk",
        "succeeded",
        2,
        2,
    )
    assert run.cursor_after == datetime(2026, 6, 1, tzinfo=UTC)
    assert sorted(m.key or "" for m in producer.sent) == ["A-1", "B-2"]


def test_the_run_records_the_url_not_a_temp_path() -> None:
    run = download(serve(export_bytes()))

    assert run.source == "https://osv.test/PyPI/all.zip"


def test_records_carry_the_url_and_the_run() -> None:
    seen: list[tuple[str, int | None]] = []
    http = httpx.Client(
        base_url="https://osv.test",
        transport=httpx.MockTransport(serve(export_bytes())),
    )

    def remember(record) -> bytes:  # type: ignore[no-untyped-def]
        seen.append((record.source, record.ingest_run_id))
        return b""

    run = ingest_download(
        ecosystem="PyPI",
        osv=OsvSource(http=http),
        producer=FakeProducer(),
        serialise=remember,
    )

    assert seen == [("https://osv.test/PyPI/all.zip", run.pk)] * 2


@pytest.mark.parametrize(
    ("handler", "label"),
    [
        (lambda r: httpx.Response(500), "http 500"),
        (time_out, "timeout"),
        (
            lambda r: httpx.Response(
                200, content=b"short", headers={"content-length": "999"}
            ),
            "short download",
        ),
    ],
)
def test_a_download_that_fails_is_a_failed_run_with_no_cursor(
    handler: Callable[[httpx.Request], httpx.Response], label: str
) -> None:
    producer = FakeProducer()

    with pytest.raises(ExportDownloadError):
        download(handler, producer)

    run = IngestRun.objects.get()
    assert (run.status, run.cursor_after) == ("failed", None)
    assert "ExportDownloadError" in run.error
    assert producer.sent == []


def test_a_truncated_zip_is_a_failed_run_with_no_cursor() -> None:
    """The download is complete by byte count, but the file isn't a valid zip."""
    whole = export_bytes()

    with pytest.raises(ExportDownloadError) as caught:
        download(serve(whole[: len(whole) // 2]))

    assert isinstance(caught.value.__cause__, zipfile.BadZipFile)
    run = IngestRun.objects.get()
    assert (run.status, run.cursor_after) == ("failed", None)
    assert "ExportDownloadError" in run.error


def test_a_baseline_blocks_a_download_before_any_request() -> None:
    IngestRun.objects.create(
        ecosystem="PyPI",
        mode="bulk",
        status="succeeded",
        cursor_after=datetime(2026, 1, 1, tzinfo=UTC),
    )
    requests: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.path)
        return httpx.Response(200, content=export_bytes())

    with pytest.raises(BaselineExistsError):
        download(handler)

    assert requests == []
    assert IngestRun.objects.count() == 1

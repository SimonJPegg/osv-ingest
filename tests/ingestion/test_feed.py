from collections.abc import Iterator
from datetime import UTC, datetime

import pytest

from ingestion.feed import (
    FeedEntry,
    MalformedFeedLine,
    changed_since,
    parse_feed_line,
)


def at(hour: int, micro: int = 0) -> datetime:
    """A UTC time on a fixed day."""
    return datetime(2026, 12, 16, hour, 0, 0, micro, tzinfo=UTC)


def test_a_line_is_a_time_and_an_id() -> None:
    entry = parse_feed_line("2026-12-16T08:30:02.532232294Z,PYSEC-2026-2946\n", 1)

    # Nanoseconds are truncated to microseconds, which is all Python holds.
    assert entry == FeedEntry(
        modified=datetime(2026, 12, 16, 8, 30, 2, 532232, tzinfo=UTC),
        osv_id="PYSEC-2026-2946",
    )


@pytest.mark.parametrize(
    ("line", "reason"),
    [
        ("PYSEC-1", "no comma"),
        ("", "no comma"),
        ("yesterday,PYSEC-1", "bad timestamp"),
        ("2026-12-16T08:30:02,PYSEC-1", "bad timestamp"),
        ("2026-12-16T08:30:02Z,", "bad id"),
        ("2026-12-16T08:30:02Z,../etc/passwd", "bad id"),
        ("2026-12-16T08:30:02Z,a/b", "bad id"),
        ("2026-12-16T08:30:02Z,PYSEC 1", "bad id"),
        ("2026-12-16T08:30:02Z,PYSEC-1,extra", "bad id"),
    ],
)
def test_a_line_that_cannot_be_read_says_why(line: str, reason: str) -> None:
    parsed = parse_feed_line(line, 7)

    assert isinstance(parsed, MalformedFeedLine)
    assert (parsed.number, parsed.reason) == (7, reason)


def test_a_malformed_line_still_gives_an_issue_key() -> None:
    assert parse_feed_line("garbage", 1).osv_id == "unknown"  # type: ignore[union-attr]
    assert parse_feed_line("2026-12-16T08:30:02Z,a/b", 1).osv_id == "a/b"  # type: ignore[union-attr]


def lines(*items: str) -> list[str]:
    """Feed lines, newest first as OSV publishes them."""
    return list(items)


def test_it_stops_at_the_first_entry_strictly_older_than_the_cursor() -> None:
    feed = lines(
        "2026-12-16T05:00:00Z,C",
        "2026-12-16T04:00:00Z,B",
        "2026-12-16T03:00:00Z,A",
        "2026-12-16T02:00:00Z,OLD",
    )

    found = list(changed_since(feed, at(3)))

    assert [e.osv_id for e in found] == ["C", "B", "A"]  # type: ignore[union-attr]


def test_an_entry_equal_to_the_cursor_is_kept() -> None:
    """Refetching a tie is harmless; missing one would lose it."""
    found = list(changed_since(lines("2026-12-16T03:00:00Z,TIE"), at(3)))

    assert [e.osv_id for e in found] == ["TIE"]  # type: ignore[union-attr]


def test_it_never_reads_past_the_stop() -> None:
    """The feed is 27,000 lines; a sync must not pay for the old ones."""
    consumed: list[str] = []

    def feed() -> Iterator[str]:
        for line in ["2026-12-16T05:00:00Z,NEW", "2026-12-16T01:00:00Z,OLD", "x", "y"]:
            consumed.append(line)
            yield line

    list(changed_since(feed(), at(3)))

    assert consumed == ["2026-12-16T05:00:00Z,NEW", "2026-12-16T01:00:00Z,OLD"]


def test_an_empty_feed_yields_nothing() -> None:
    assert list(changed_since([], at(3))) == []


def test_a_feed_with_nothing_newer_yields_nothing() -> None:
    assert list(changed_since(lines("2026-12-16T01:00:00Z,OLD"), at(3))) == []


def test_malformed_lines_pass_through_without_stopping_the_scan() -> None:
    feed = lines(
        "2026-12-16T05:00:00Z,NEW",
        "garbage",
        "",
        "2026-12-16T04:00:00Z,MID",
        "2026-12-16T01:00:00Z,OLD",
    )

    found = list(changed_since(feed, at(3)))

    assert [type(f).__name__ for f in found] == [
        "FeedEntry",
        "MalformedFeedLine",
        "FeedEntry",
    ]
    assert found[1].number == 2  # type: ignore[union-attr]

"""Read OSV's change feed: `<modified>,<id>` lines, newest first."""

import re
from collections.abc import Iterable, Iterator
from datetime import datetime

from pydantic import AwareDatetime, BaseModel, ConfigDict


class FeedEntry(BaseModel):
    """One record the feed says changed, and when."""

    model_config = ConfigDict(frozen=True)

    modified: AwareDatetime
    osv_id: str


class MalformedFeedLine(BaseModel):
    """A line we couldn't read; it is reported and skipped, never guessed at."""

    model_config = ConfigDict(frozen=True)

    number: int
    text: str
    reason: str

    @property
    def osv_id(self) -> str:
        """The ID part if there was one, else a placeholder, so the issue has a key."""
        _, comma, rest = self.text.partition(",")
        return (rest.strip()[:128] if comma else "") or "unknown"


def _valid_id(osv_id: str) -> bool:
    """IDs come off the network and become URL paths: allow only what OSV uses."""
    return re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]*", osv_id) is not None


def _read_time(text: str) -> datetime | None:
    """A timezone-aware time, or None. Nanoseconds are truncated to microseconds."""
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def parse_feed_line(line: str, number: int) -> FeedEntry | MalformedFeedLine:
    """Read one line, or say exactly why it can't be read."""
    text = line.strip()
    when_text, comma, osv_id = text.partition(",")
    if not comma:
        return MalformedFeedLine(number=number, text=text, reason="no comma")
    modified = _read_time(when_text)
    if modified is None:
        return MalformedFeedLine(number=number, text=text, reason="bad timestamp")
    if not _valid_id(osv_id):
        return MalformedFeedLine(number=number, text=text, reason="bad id")
    return FeedEntry(modified=modified, osv_id=osv_id)


def changed_since(
    lines: Iterable[str], cursor: datetime
) -> Iterator[FeedEntry | MalformedFeedLine]:
    """Entries at or after the cursor, stopping at the first older one."""
    # The feed is newest first, so everything after the first older entry is older too.
    # Equal times are kept: refetching a tie is harmless, missing one is not.
    for number, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        parsed = parse_feed_line(line, number)
        if isinstance(parsed, FeedEntry) and parsed.modified < cursor:
            return
        yield parsed

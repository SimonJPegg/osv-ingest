from datetime import UTC, datetime, timedelta

import pytest
from confluent_kafka import Message

from ingestion.dlq import dead_letter, dead_letter_key
from ingestion.exceptions import MissingMessagePositionError
from osv_pipeline.exceptions import RecordParseError
from tests.ingestion.codecs import read_dead_letter, write_dead_letter


def failed_parse() -> RecordParseError:
    """A RecordParseError chained to its cause, as `raise ... from exc` leaves it."""
    error = RecordParseError()
    error.__cause__ = KeyError("modified")
    return error


def test_a_dead_letter_records_the_error_chain_and_the_time() -> None:
    """The class, message and cause are all kept, with a UTC timestamp."""
    message = Message(topic="osv.raw.pypi", partition=2, offset=9, key=b"X", value=b"v")

    letter = dead_letter(
        message, failed_parse(), stage="pypi-processor", ecosystem=None
    )

    assert (letter.error_type, letter.error_message) == (
        "RecordParseError",
        "payload is not a valid OSV record",
    )
    assert letter.error_detail == "KeyError: 'modified'"
    assert datetime.now(UTC) - letter.failed_at < timedelta(seconds=5)


def test_an_error_without_a_cause_has_no_detail() -> None:
    """Not every failure wraps another; the detail is then simply absent."""
    message = Message(topic="t", partition=0, offset=0, key=b"X", value=b"v")

    letter = dead_letter(message, RecordParseError(), stage="s", ecosystem="PyPI")

    assert letter.error_detail is None


def test_a_non_utf8_key_still_yields_an_osv_id() -> None:
    """Keys are OSV IDs; a corrupt one is replaced, not fatal, and kept verbatim."""
    message = Message(topic="t", partition=0, offset=0, key=b"X-\xff", value=None)

    letter = dead_letter(message, RecordParseError(), stage="s", ecosystem=None)

    assert (letter.osv_id, letter.original_key) == ("X-\ufffd", b"X-\xff")
    assert dead_letter_key(letter) == "X-\ufffd"


def test_a_message_without_a_position_cannot_be_dead_lettered() -> None:
    """Consumed messages always have one; a missing one is a bug, not a record."""
    with pytest.raises(MissingMessagePositionError):
        dead_letter(Message(value=b"x"), RecordParseError(), stage="s", ecosystem=None)


def surrogate_failure() -> RecordParseError:
    """An error whose message and cause both carry a lone surrogate."""
    error = RecordParseError()
    error.__cause__ = ValueError("bad \ud800 value")
    return error


def test_text_avro_cannot_encode_is_replaced_so_the_letter_always_encodes() -> None:
    """A lone surrogate in a field would otherwise fail the encode on every replay."""
    message = Message(topic="t", partition=0, offset=0, key=b"X", value=b"v")

    letter = dead_letter(
        message,
        surrogate_failure(),
        stage="s",
        ecosystem="PyPI",
        osv_id="GHSA-\udc80",
    )

    assert letter.error_detail == "ValueError: bad ? value"
    assert letter.osv_id == "GHSA-?"
    assert read_dead_letter(write_dead_letter(letter)) == letter


def test_ordinary_text_is_left_exactly_as_it_was() -> None:
    """Only unencodable characters change; accents and symbols pass through."""
    error = RecordParseError()
    error.__cause__ = ValueError("caf\u00e9 \u2713")
    message = Message(topic="t", partition=0, offset=0, key=b"X", value=b"v")

    letter = dead_letter(message, error, stage="s", ecosystem=None)

    assert letter.error_detail == "ValueError: caf\u00e9 \u2713"

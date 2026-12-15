"""Test codecs shared by stage tests: real Avro for dead letters, no registry."""

import io
import json
from pathlib import Path
from typing import Any

import fastavro

from osv_pipeline.messages import DeadLetter


def dead_letter_schema() -> Any:
    """The real contract, so dead-letter tests also exercise the .avsc."""
    path = Path(__file__).parents[2] / "schemas" / "dead_letter" / "v1.avsc"
    return fastavro.parse_schema(json.loads(path.read_text()))


def write_dead_letter(letter: DeadLetter) -> bytes:
    """Real Avro, because JSON can't carry a dead letter's non-UTF-8 original bytes."""
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, dead_letter_schema(), letter.model_dump())
    return buffer.getvalue()


def read_dead_letter(data: bytes) -> DeadLetter:
    """Decode what write_dead_letter produced."""
    decoded = fastavro.schemaless_reader(io.BytesIO(data), dead_letter_schema())
    return DeadLetter.model_validate(decoded)


def osv_fixture(osv_id: str) -> str:
    """A real OSV record saved from the PyPI feed."""
    path = Path(__file__).parents[1] / "fixtures" / "osv" / f"{osv_id}.json"
    return path.read_text()

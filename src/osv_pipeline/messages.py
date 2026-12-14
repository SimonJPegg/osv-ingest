from pydantic import AwareDatetime, BaseModel, ConfigDict


class RawRecord(BaseModel):
    """In-code mirror of schemas/raw_record/v1.avsc; tests keep the two in step."""

    # AwareDatetime: Avro timestamps are UTC instants, so naive datetimes are a bug.
    model_config = ConfigDict(frozen=True, extra="forbid")

    osv_id: str
    ecosystem: str
    modified: AwareDatetime | None = None
    fetched_at: AwareDatetime
    source: str
    ingest_run_id: int | None = None
    payload: str

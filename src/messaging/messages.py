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


class ProcessedAdvisory(BaseModel):
    """In-code mirror of schemas/processed_advisory/v1.avsc; tests keep them in step."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    osv_id: str
    ecosystem: str
    modified: AwareDatetime
    published: AwareDatetime | None = None
    withdrawn: AwareDatetime | None = None
    summary: str | None = None
    details: str | None = None
    schema_version: str | None = None
    processor_version: int
    payload: str


class IngestIssue(BaseModel):
    """In-code mirror of schemas/ingest_issue/v1.avsc: a caveat on a passed record."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    osv_id: str
    ecosystem: str
    stage: str
    reason: str
    detail: str
    occurred_at: AwareDatetime
    ingest_run_id: int | None = None


class DeadLetter(BaseModel):
    """In-code mirror of schemas/dead_letter/v1.avsc: a message a stage gave up on."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    stage: str
    error_type: str
    error_message: str
    error_detail: str | None = None
    source_topic: str
    source_partition: int
    source_offset: int
    original_key: bytes | None = None
    original_value: bytes | None = None
    osv_id: str | None = None
    ecosystem: str | None = None
    failed_at: AwareDatetime

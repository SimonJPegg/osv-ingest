from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class OsvRecord(BaseModel):
    """The OSV fields we read; tolerant, because one feed mixes schema 1.7 to 1.9."""

    # extra="ignore": unknown and not-yet-modelled fields (affected, aliases...) pass.
    model_config = ConfigDict(frozen=True, extra="ignore")

    # The two fields the OSV schema requires; everything else is optional.
    id: str = Field(min_length=1)
    modified: AwareDatetime
    published: AwareDatetime | None = None
    withdrawn: AwareDatetime | None = None
    summary: str | None = None
    details: str | None = None
    schema_version: str | None = None

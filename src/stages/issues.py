from collections.abc import Callable
from datetime import UTC, datetime

from loguru import logger

from messaging.kafka import issues_topic
from messaging.messages import IngestIssue, RawRecord
from messaging.publish import Outbound
from stages.processing.schema_validation import SchemaFinding


def new_issue(finding: SchemaFinding, raw: RawRecord, *, stage: str) -> IngestIssue:
    """Turn a finding on one raw record into the message that reports it."""
    return IngestIssue(
        osv_id=raw.osv_id,
        ecosystem=raw.ecosystem,
        stage=stage,
        reason=finding.reason,
        detail=finding.detail,
        occurred_at=datetime.now(UTC),
        # Lets an issue point back at the run that published the record.
        ingest_run_id=raw.ingest_run_id,
    )


def to_issues_topic(
    issue: IngestIssue, encode: Callable[[IngestIssue], bytes]
) -> Outbound:
    """Log and encode an issue; keyed by OSV ID so one record's issues stay ordered."""
    logger.warning(
        "issue on {} in {}: {} ({})",
        issue.osv_id,
        issue.stage,
        issue.reason,
        issue.detail,
    )
    return Outbound(topic=issues_topic(), key=issue.osv_id, value=encode(issue))

from clickhouse_backend import models as clickhouse
from django.db import models
from django.utils import timezone


class IngestRun(models.Model):
    """Audit trail for each fetch run; its cursor drives the next incremental sync."""

    class Mode(models.TextChoices):
        BULK = "bulk"
        SYNC = "sync"

    class Status(models.TextChoices):
        RUNNING = "running"
        SUCCEEDED = "succeeded"
        FAILED = "failed"

    ecosystem = models.CharField(max_length=64)
    mode = models.CharField(max_length=16, choices=Mode.choices)
    status = models.CharField(
        max_length=16, choices=Status.choices, default=Status.RUNNING
    )
    source = models.CharField(max_length=512)
    started_at = models.DateTimeField(default=timezone.now)
    finished_at = models.DateTimeField(null=True, blank=True)
    fetched = models.PositiveIntegerField(default=0)
    published = models.PositiveIntegerField(default=0)
    # Newest `modified` seen; set only on success so a failed run never moves it.
    cursor_after = models.DateTimeField(null=True, blank=True)
    error = models.TextField(blank=True)

    class Meta:
        indexes = [models.Index(fields=["ecosystem", "status", "started_at"])]

    def __str__(self) -> str:
        return f"{self.ecosystem} {self.mode} #{self.pk} ({self.status})"


class IngestionIssue(clickhouse.ClickhouseModel):
    """Read-only view of ClickHouse's ingest_issues: issues and dead letters."""

    occurred_at = clickhouse.DateTime64Field()
    outcome = clickhouse.StringField(low_cardinality=True)
    stage = clickhouse.StringField(low_cardinality=True)
    reason = clickhouse.StringField(low_cardinality=True)
    detail = clickhouse.StringField()
    osv_id = clickhouse.StringField()
    ecosystem = clickhouse.StringField(low_cardinality=True)
    ingest_run_id = clickhouse.Int64Field(null=True)
    source_topic = clickhouse.StringField(low_cardinality=True)
    source_partition = clickhouse.Int32Field(null=True)
    source_offset = clickhouse.Int64Field(null=True)
    kafka_topic = clickhouse.StringField(low_cardinality=True)
    kafka_partition = clickhouse.UInt64Field()
    # Django needs a primary key and the table has none. A row is really identified by
    # (kafka_topic, kafka_partition, kafka_offset), but the admin rejects composite
    # keys. This one isn't unique across partitions, so nothing may look a row up by pk.
    kafka_offset = clickhouse.UInt64Field(primary_key=True)

    class Meta:
        # init.sql owns the table. Django must never create, alter or drop it.
        managed = False
        db_table = "ingest_issues"
        ordering = ["-occurred_at"]

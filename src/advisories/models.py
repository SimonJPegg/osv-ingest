from django.contrib.postgres.indexes import GinIndex, OpClass
from django.db import models
from django.db.models.fields.json import KeyTransform


class Advisory(models.Model):
    """One OSV record, whichever ecosystem feeds it; the newest copy's fields win."""

    osv_id = models.CharField(max_length=128, unique=True)
    modified = models.DateTimeField()
    published = models.DateTimeField(null=True, blank=True)
    # Kept, not deleted: matching excludes withdrawn records, ingestion doesn't.
    withdrawn = models.DateTimeField(null=True, blank=True)
    # Django convention: empty text is "", not NULL, so there's one "absent" value.
    summary = models.TextField(blank=True)
    details = models.TextField(blank=True)
    schema_version = models.CharField(max_length=16, blank=True)
    # The original record, parsed, so SQL can reach fields we don't model yet.
    raw = models.JSONField()
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name_plural = "advisories"
        # "Which records name this ID?" uses these instead of a table scan.
        indexes = [
            GinIndex(KeyTransform("aliases", "raw"), name="advisory_aliases_gin"),
            GinIndex(KeyTransform("upstream", "raw"), name="advisory_upstream_gin"),
            # jsonb_path_ops is smaller and faster than the default, and we only use @>.
            GinIndex(
                OpClass(KeyTransform("affected", "raw"), name="jsonb_path_ops"),
                name="advisory_affected_gin",
            ),
        ]

    def __str__(self) -> str:
        return self.osv_id


class AdvisorySource(models.Model):
    """One ecosystem's view of an advisory; ingest jobs never overwrite each other."""

    advisory = models.ForeignKey(
        Advisory, on_delete=models.CASCADE, related_name="sources"
    )
    # Django adds <fk>_id for every ForeignKey; declared so type checkers see it.
    advisory_id: int
    ecosystem = models.CharField(max_length=64)
    # Together these decide whether an incoming message is newer than what we hold.
    modified = models.DateTimeField()
    processor_version = models.PositiveIntegerField()
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["advisory", "ecosystem"], name="unique_advisory_ecosystem"
            )
        ]

    def __str__(self) -> str:
        return f"{self.advisory_id} via {self.ecosystem}"

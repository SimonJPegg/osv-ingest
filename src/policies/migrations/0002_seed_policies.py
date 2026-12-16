from django.db import migrations
from django.db.migrations.state import StateApps
from django.db.backends.base.schema import BaseDatabaseSchemaEditor

BLOCK_MALWARE = """\
# Block a package when the primary record of any vulnerability is from MAL.
deny contains reason if {
    some v in input.vulnerabilities
    v.primary.source == "MAL"
    reason := {
        "vulnerability": v.id,
        "record": v.primary.id,
        "message": "malicious package",
    }
}
"""

# Reads the label only: GHSA records have one (LOW, MODERATE, HIGH, CRITICAL), PYSEC
# records carry CVSS vectors but no label, so they never match this policy.
BLOCK_SEVERE = """\
# Block a package when the primary record of any vulnerability is HIGH or CRITICAL.
deny contains reason if {
    some v in input.vulnerabilities
    v.primary.severity.label in {"HIGH", "CRITICAL"}
    reason := {
        "vulnerability": v.id,
        "record": v.primary.id,
        "message": sprintf("%s severity vulnerability", [v.primary.severity.label]),
    }
}
"""


def seeds() -> tuple[dict[str, str], ...]:
    """The two starter policies, enabled, as rows only: no call to OPA from a migration."""
    return (
        {
            "name": "block_malware",
            "description": "Block packages with a malware (MAL) record.",
            "body": BLOCK_MALWARE,
        },
        {
            "name": "block_severe",
            "description": (
                "Block packages with a HIGH or CRITICAL vulnerability. Uses the "
                "severity label, so records with only CVSS vectors are not matched."
            ),
            "body": BLOCK_SEVERE,
        },
    )


def add_seeds(apps: StateApps, schema_editor: BaseDatabaseSchemaEditor) -> None:
    """Create each seed once, leaving an edited policy alone on a re-run."""
    policy = apps.get_model("policies", "Policy")
    for seed in seeds():
        policy.objects.get_or_create(name=seed["name"], defaults=seed)


def remove_seeds(apps: StateApps, schema_editor: BaseDatabaseSchemaEditor) -> None:
    """Undo the migration by deleting the seeds by name."""
    policy = apps.get_model("policies", "Policy")
    policy.objects.filter(name__in=[seed["name"] for seed in seeds()]).delete()


class Migration(migrations.Migration):
    dependencies = [("policies", "0001_initial")]

    operations = [migrations.RunPython(add_seeds, remove_seeds)]

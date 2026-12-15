from django.db.models import Q, QuerySet

from advisories.models import Advisory


def records_with_key(key: str) -> QuerySet[Advisory]:
    """Every record whose own ID, aliases or upstream IDs include this key."""
    # Each branch has its own index (unique osv_id, GIN on aliases, GIN on upstream),
    # so Postgres can OR them together instead of scanning the table.
    return Advisory.objects.filter(
        Q(osv_id=key)
        | Q(raw__aliases__contains=[key])
        | Q(raw__upstream__contains=[key])
    ).order_by("osv_id")

from rest_framework import serializers

# Output serializers list every field, as in advisories.serializers. The input
# serializer is the only one that validates.


class PackageSubjectSerializer(serializers.Serializer):
    """The package version a verdict is about."""

    ecosystem = serializers.CharField()
    name = serializers.CharField()
    version = serializers.CharField()


class PolicyVerdictSerializer(serializers.Serializer):
    """One policy's decision; reasons are whatever JSON the policy produced."""

    name = serializers.CharField()
    blocked = serializers.BooleanField()
    reasons = serializers.ListField(child=serializers.JSONField())


class PackageVerdictSerializer(serializers.Serializer):
    """Would this package version be blocked, and which policies say so."""

    package = PackageSubjectSerializer()
    blocked = serializers.BooleanField()
    policies = PolicyVerdictSerializer(many=True)


class AdvisoryVerdictSerializer(serializers.Serializer):
    """Which policies fire on the vulnerabilities behind an advisory ID."""

    id = serializers.CharField()
    blocked = serializers.BooleanField()
    policies = PolicyVerdictSerializer(many=True)
    vulnerabilities = serializers.ListField(child=serializers.CharField())


class BatchErrorSerializer(serializers.Serializer):
    """An item that couldn't be checked, with the package as it was submitted."""

    package = PackageSubjectSerializer()
    error = serializers.CharField()


class BatchSummarySerializer(serializers.Serializer):
    """Counts over the batch."""

    total = serializers.IntegerField()
    blocked = serializers.IntegerField()
    errors = serializers.IntegerField()
    by_policy = serializers.DictField(child=serializers.IntegerField())


class PackageRequestSerializer(serializers.Serializer):
    """One submitted package version. Ecosystem support is judged per item later."""

    ecosystem = serializers.CharField()
    name = serializers.CharField()
    version = serializers.CharField()


class BatchRequestSerializer(serializers.Serializer):
    """A non-empty list of packages, capped so one request can't hold OPA for long."""

    packages = serializers.ListField(
        child=PackageRequestSerializer(), allow_empty=False, max_length=100
    )

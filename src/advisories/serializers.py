from rest_framework import serializers

# Output only: these shape what the API says about values our own code already built,
# so they declare fields explicitly and never validate input.


class EventSerializer(serializers.Serializer):
    """One step in a range: introduced, fixed, last_affected or limit."""

    kind = serializers.CharField()
    value = serializers.CharField()


class RangeSerializer(serializers.Serializer):
    """A range's version scheme and its ordered events."""

    type = serializers.CharField()
    events = EventSerializer(many=True)


class AffectedPackageSerializer(serializers.Serializer):
    """What one affected entry says about a package."""

    ecosystem = serializers.CharField()
    name = serializers.CharField()
    purl = serializers.CharField(allow_null=True)
    versions = serializers.ListField(child=serializers.CharField())
    ranges = RangeSerializer(many=True)


class PackageRefSerializer(serializers.Serializer):
    """A package named by a record, without the version detail."""

    ecosystem = serializers.CharField()
    name = serializers.CharField()
    purl = serializers.CharField(allow_null=True)


class SeverityVectorSerializer(serializers.Serializer):
    """A scoring vector, e.g. a CVSS_V3 vector string."""

    type = serializers.CharField()
    score = serializers.CharField()


class SeveritySerializer(serializers.Serializer):
    """A record's severity: GHSA's label and CVSS vectors, each possibly absent."""

    label = serializers.CharField(allow_null=True)
    vectors = SeverityVectorSerializer(many=True)


class ReferenceSerializer(serializers.Serializer):
    """A link the record cites."""

    type = serializers.CharField()
    url = serializers.CharField()


class RecordSerializer(serializers.Serializer):
    """One record in the ID lookup, withdrawn or not."""

    id = serializers.CharField(source="osv_id")
    source = serializers.CharField(source="prefix")
    rank = serializers.IntegerField()
    modified = serializers.DateTimeField()
    withdrawn = serializers.DateTimeField(allow_null=True)
    summary = serializers.CharField(allow_blank=True)
    severity = SeveritySerializer()
    references = ReferenceSerializer(many=True)
    packages = AffectedPackageSerializer(many=True)


class IdLookupSerializer(serializers.Serializer):
    """The answer to 'what is this ID, and which packages does it affect?'"""

    id = serializers.CharField(source="key")
    primary = serializers.CharField(allow_null=True)
    packages = PackageRefSerializer(many=True)
    records = RecordSerializer(many=True)


class FindingSerializer(serializers.Serializer):
    """One record that applies to the package version, and the entries that matched."""

    id = serializers.CharField(source="osv_id")
    source = serializers.CharField(source="prefix")
    rank = serializers.IntegerField()
    modified = serializers.DateTimeField()
    summary = serializers.CharField(allow_blank=True)
    severity = SeveritySerializer()
    references = ReferenceSerializer(many=True)
    matched = AffectedPackageSerializer(many=True)


class VulnerabilitySerializer(serializers.Serializer):
    """Records about one vulnerability, with the most authoritative one marked."""

    id = serializers.CharField(source="display_id")
    group = serializers.CharField(source="key")
    primary = FindingSerializer()
    records = FindingSerializer(many=True)


class PackageQuerySerializer(serializers.Serializer):
    """The package and version that was asked about, as we read them."""

    ecosystem = serializers.CharField()
    name = serializers.CharField()
    version = serializers.CharField()


class PackageAdvisoriesSerializer(serializers.Serializer):
    """The answer to 'which vulnerabilities affect this package version?'"""

    package = PackageQuerySerializer()
    vulnerabilities = VulnerabilitySerializer(many=True)

import json

from policies.inputs import PackageSubject, advisory_input, package_input
from tests.policies.builders import group


def test_a_package_input_names_the_package_and_each_vulnerability() -> None:
    subject = PackageSubject(ecosystem="PyPI", name="django", version="3.0.6")

    document = package_input(subject, [group()]).document()

    assert document["package"] == {
        "ecosystem": "PyPI",
        "name": "django",
        "version": "3.0.6",
    }
    (vulnerability,) = document["vulnerabilities"]
    assert (vulnerability["id"], vulnerability["group"]) == ("CVE-1", "CVE-1")


def test_records_use_the_names_policies_read() -> None:
    """`id` and `source`, not our internal `osv_id` and `prefix`."""
    subject = PackageSubject(ecosystem="PyPI", name="django", version="3.0.6")

    document = package_input(subject, [group()]).document()

    primary = document["vulnerabilities"][0]["primary"]
    assert (primary["id"], primary["source"], primary["rank"]) == ("GHSA-1", "GHSA", 2)
    assert primary["severity"]["label"] == "HIGH"
    assert "osv_id" not in primary
    assert "prefix" not in primary
    assert "groups" not in primary


def test_the_document_is_plain_json() -> None:
    """OPA is sent JSON, so datetimes must already be strings."""
    subject = PackageSubject(ecosystem="PyPI", name="django", version="3.0.6")

    document = package_input(subject, [group()]).document()

    assert json.loads(json.dumps(document)) == document
    assert document["vulnerabilities"][0]["primary"]["modified"].startswith(
        "2024-01-01"
    )


def test_an_advisory_input_has_a_null_package() -> None:
    document = advisory_input([group()]).document()

    assert document["package"] is None
    assert len(document["vulnerabilities"]) == 1


def test_no_groups_gives_an_empty_list_not_a_missing_key() -> None:
    """A policy iterating `input.vulnerabilities` must always find the key."""
    subject = PackageSubject(ecosystem="PyPI", name="django", version="3.0.7")

    assert package_input(subject, []).document()["vulnerabilities"] == []

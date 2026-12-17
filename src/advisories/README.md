# advisories

Owns the advisory tables and provides two endpoints that answer:

* which vulnerabilities affect a package version
* which advisory records go by this ID

## Storing a record

`Advisory` is one row per OSV ID, with the original record in `raw` (a `jsonb` column). `AdvisorySource` is one row per advisory and ecosystem, holding that ecosystem's `modified` and `processor_version`. The sink in [`stages`](../stages/README.md) calls `services.store_advisory` once per message.

`compare` decides the outcome. No stored row is `created`. A later `modified` is `updated`, an earlier one is `stale`. With the same `modified`, a higher `processor_version` is `updated` and a lower one `stale`. Everything equal is `unchanged`, which is a replay, and nothing is written.

The shared fields on `Advisory` are rewritten only when the incoming copy is at least as new as the stored `modified`. So when two ecosystems carry the same record, the newest copy wins.

`select_for_update()` is Django's `SELECT ... FOR UPDATE`. It locks the rows it reads until the transaction ends, so two sinks handling one advisory take turns.

## A package lookup

```mermaid
sequenceDiagram
    participant Caller
    participant P as pypi_vulnerabilities
    participant PG as Postgres
    participant M as matching_entries
    participant G as group_findings

    Caller->>P: name, version
    break version isn't PEP 440
        P-->>Caller: raises InvalidVersionError
    end
    P->>PG: live records whose affected list names the package
    PG-->>P: candidates
    loop each candidate
        P->>M: its PyPI entries, version
        M-->>P: entries that cover the version, maybe none
    end
    P->>G: a Finding per record that matched
    G-->>P: groups, each with a primary
    P-->>Caller: VulnerabilityGroups
```

## An ID lookup

```mermaid
sequenceDiagram
    participant Caller
    participant L as records.lookup_id
    participant PG as Postgres

    Caller->>L: an ID (CVE, GHSA, PYSEC, MAL)
    L->>PG: records whose own ID, aliases or upstream include it
    PG-->>L: records, maybe none
    break no records
        L-->>Caller: raises RecordNotFoundError
    end
    L-->>Caller: records best first, the primary, their PyPI packages
```

## Notes

- A record's keys are its own ID, its `aliases` and its `upstream` IDs. `lookup.records_with_key` returns every record whose keys include the one asked for. It goes one level deep.
- `identity.group_keys` decides which groups a record joins: its CVEs, else its GHSAs, else its own ID. A record with several CVEs joins each CVE's group, and the groups aren't merged.
- `matching.py` compares versions with PEP 440 through the `packaging` library. A version is affected if it's listed exactly or falls inside an `ECOSYSTEM` range. Any other range type, `GIT` included, never matches. A range with an event that isn't PEP 440 never matches either. 
- Withdrawn records are left out of package lookups and groups.


## Errors

| Error | Category | Raised when |
|---|---|---|
| `InvalidVersionError` | `RequestError` | The version asked about isn't PEP 440 (400) |
| `RecordNotFoundError` | `RequestError` | No stored record goes by the ID (404) |
| `MalformedAffectedError` | `RecordError` | A stored record's `affected` isn't shaped as OSV says |
| `UnreadableRecordError` | DRF `APIException` | The view's 500 for a `MalformedAffectedError` |

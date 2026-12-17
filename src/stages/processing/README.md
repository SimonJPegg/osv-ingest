# processing

The pure core of the processor. It turns one raw OSV record into a `ProcessedAdvisory`, and checks the record for caveats. It imports no Django and does no I/O. The processor in [`stages`](../README.md) calls it and decides what to do with the result.

## One record

The caller runs `process()` first, then the checks. `process()` either returns an advisory or raises. The checks return findings and never reject a record.

```mermaid
sequenceDiagram
    participant Caller
    participant P as process()
    participant V as validate_schema()
    participant C as spec.checks

    Caller->>P: RawRecord, ProcessorSpec
    break id or modified unreadable, or id differs from the key
        P-->>Caller: raises RecordParseError or RecordIdMismatchError
    end
    P-->>Caller: ProcessedAdvisory
    Caller->>V: payload, validators
    V-->>Caller: findings (schema_invalid, unknown_schema_version), maybe none
    Caller->>C: payload
    C-->>Caller: findings (PyPI: non_normalised_package_name), maybe none
```

The checks only run once `process()` has succeeded, so a finding always belongs to a record that went through.

## Notes

- `OsvRecord` (`schema.py`) reads `id`, `modified` and a few optional fields, and ignores everything else. The original JSON is carried untouched in `payload`.
- `choose_version` uses the version the record declares. With no `schema_version` it uses 1.0.0.

## Errors

| Error | Category | Raised when |
|---|---|---|
| `RecordParseError` | `RecordError` | The payload isn't JSON, or `id` or `modified` is missing or unreadable |
| `RecordIdMismatchError` | `RecordError` | The payload's `id` differs from the message key |
| `NoOsvSchemasError` | `StateError` | Validation runs with no schemas at all |

## How it was tested

Everything is a plain unit test with no services, because nothing here does I/O.

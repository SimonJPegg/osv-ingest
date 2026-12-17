# ingestion

Fetches PyPI records from OSV's bucket and publishes them, untouched, to `osv.raw.pypi`. A bootstrap publishes OSV's whole export once. After that, a sync fetches only what changed. `IngestRun` rows in Postgres record every run and hold the cursor the next sync starts from.

Everything after `osv.raw.pypi` is in [`stages`](../stages/README.md). The publishing is in [`messaging`](../messaging/README.md).

## Entry points

| How | Runs | Lock |
|---|---|---|
| `pypi_ingest` | Downloads `all.zip` and bootstraps | No |
| `pypi_ingest --zip PATH` | Bootstraps from a local copy | No |
| `pypi_ingest --sync` | Syncs, refusing if another sync holds the lock | Yes |
| Celery task `ingestion.tasks.sync_ecosystem` | Syncs every five minutes (beat), skipping if the lock is held | Yes |

`pypi_ingest` is a management command, run from the host. The Celery worker runs the task in its own container. Both call into `jobs.py`, the only place the real Kafka, registry and HTTP clients are built.

## A bootstrap

```mermaid
sequenceDiagram
    participant Caller
    participant B as runs._bootstrap
    participant PG as Postgres
    participant OSV
    participant P as publish_records

    Caller->>B: ecosystem, zip or download
    B->>PG: has_baseline?
    break a succeeded run with a cursor exists
        B-->>Caller: raises BaselineExistsError
    end
    B->>PG: IngestRun (bulk, running)
    B->>OSV: download all.zip to a temp file (download only)
    B->>P: every record in the zip, as RawRecord
    P-->>B: PublishOutcome
    break not every record confirmed
        B->>PG: run failed, no cursor
        B-->>Caller: raises PublishIncompleteError
    end
    B->>PG: run succeeded, cursor = newest modified
    B-->>Caller: IngestRun
```

## A sync

```mermaid
sequenceDiagram
    participant Caller
    participant S as sync_ecosystem
    participant PG as Postgres
    participant OSV
    participant P as publish_records

    Caller->>S: ecosystem
    S->>PG: baseline_cursor
    break no succeeded run with a cursor
        S-->>Caller: raises NoBaselineError
    end
    S->>PG: IngestRun (sync, running)
    S->>OSV: GET modified_id.csv
    OSV-->>S: lines, newest first
    loop each line until one is older than the cursor
        S->>OSV: GET <id>.json
        alt fetched
            OSV-->>S: the record
        else fetch failed
            OSV-->>S: error, noted as a fetch_error issue
        end
    end
    S->>P: the fetched records
    P-->>S: PublishOutcome
    S->>S: send the issues to osv.issues
    break records or issues not confirmed, or the feed unreadable
        S->>PG: run failed, no cursor
        S-->>Caller: raises
    end
    S->>PG: run succeeded, cursor held back before the oldest failure
    S-->>Caller: IngestRun
```

## Notes

- A baseline is a succeeded run with a non-null `cursor_after` (`runs.has_baseline`). A bootstrap refuses when one exists, because republishing an old export over newer synced records would put stale versions back on the compacted topic.
- `changed_since` (`feed.py`) stops at the first line strictly older than the cursor. A line equal to it is kept. 
- A record that can't be fetched doesn't fail the run. `next_cursor` stops the cursor just before the oldest failure, so the next sync lists it again.
- A sync that finds nothing new succeeds with `cursor_after` empty.
- The lock (`locks.ecosystem_lock`) is a Postgres advisory lock taken with `pg_try_advisory_lock`. It's held by the database session, so Postgres releases it if the process dies. Only syncs take it. 
- The Celery task has no retries and no result backend. The next tick is the retry.
- `ensure_topics` creates all four topics and registers their schemas 

## Errors

| Error | Category | Raised when |
|---|---|---|
| `BaselineExistsError` | `StateError` | A bootstrap is asked for when a baseline exists |
| `NoBaselineError` | `StateError` | A sync is asked for when there's no baseline |
| `IngestAlreadyRunningError` | `StateError` | `pypi_ingest --sync` finds the lock held |
| `FeedUnavailableError` | `InfrastructureError` | `modified_id.csv` can't be read |
| `ExportDownloadError` | `InfrastructureError` | `all.zip` fails to download, arrives shorter than its `Content-Length`, or isn't a valid zip |
| `RecordFetchError` | `RecordError` | One record can't be fetched. The sync catches it and carries on |

The command wraps `StateError` and `InfrastructureError` in Django's `CommandError`, so you get one line instead of a traceback.

# stages

The two long-running consumers. The processor reads `osv.raw.pypi` and writes `osv.processed`, `osv.issues` and `osv.dlq`. The sink reads `osv.processed` and writes the advisory tables in Postgres. Each runs in its own container from the shared image. The container's command is a management command (`pypi_process`, `postgres_sink`), which starts the process with Django's settings and apps loaded, and it runs until it gets SIGTERM.

The turning of one record into an advisory is in [`processing`](processing/README.md). The publishing and delivery reports are in [`messaging`](../messaging/README.md).

## A processor batch

```mermaid
sequenceDiagram
    participant K as Kafka
    participant B as process_batch
    participant R as route
    participant S as send_and_flush

    K->>B: up to a batch of raw messages
    loop each message
        B->>R: message
        alt the record is usable
            R-->>B: advisory, plus one issue per finding
        else a RecordError (bad bytes, bad JSON, wrong key, can't encode)
            R-->>B: one dead letter
        end
    end
    B->>S: everything, across three topics
    S-->>B: DeliveryReport
    break not every message confirmed
        B-->>K: raises PublishIncompleteError, nothing committed
    end
    B->>K: commit
```

## A sink batch

```mermaid
sequenceDiagram
    participant K as Kafka
    participant B as sink_batch
    participant St as _store
    participant PG as Postgres
    participant S as send_and_flush

    K->>B: up to a batch of processed messages
    B->>PG: begin transaction
    loop each message
        B->>St: message
        St->>PG: savepoint, store_advisory
        alt stored
            PG-->>St: created, updated, unchanged or stale
        else DataError or IntegrityError
            PG-->>St: rolled back to the savepoint
            St-->>St: becomes a dead letter
        end
        St-->>B: result or dead letter
    end
    B->>PG: commit
    B->>S: dead letters
    S-->>B: DeliveryReport
    break not every dead letter confirmed
        B-->>K: raises PublishIncompleteError, nothing committed to Kafka
    end
    B->>K: commit
```

## Notes

- Only `DataError` and `IntegrityError` dead-letter a message. Any other database error crashes the stage.
- `route` catches `RecordError` and nothing else. An infrastructure failure (the broker, the registry, a lost database connection) isn't the record's fault, so it propagates, the container restarts (`restart: unless-stopped`) and the batch replays.

- The sink commits Postgres, then flushes its dead letters, then commits Kafka. A crash between the database commit and the Kafka commit replays the batch. Every row then comes back `unchanged`, because `store_advisory` treats an equal `modified` and `processor_version` as a replay (see [`advisories`](../advisories/README.md)).
- `transaction.atomic()` is Django's transaction block. Nested inside another one it becomes a savepoint. The whole batch is one transaction, and `store_advisory` is itself `@transaction.atomic`, so each message is a savepoint. A row Postgres rejects rolls back alone and the rest still commit.

- Django normally tidies database connections at the end of each web request. A consumer loop has no requests, so `_with_fresh_connection` in `jobs.py` calls `close_old_connections()` before each batch. It lives there and not in `sink_batch`, because inside a test's transaction it would close the test's own connection.
- `stop_on_signals` turns SIGTERM into a flag that `run_until_stopped` checks between batches, so the batch in hand finishes and the consumer leaves its group cleanly.
- `dead_letter()` replaces lone surrogates in its text fields with `?`. Avro can't encode them, and a dead letter that can't be encoded would crash the stage on every replay.
- `measured` wraps each batch handler for Prometheus. A batch that raises counts nothing, because it will be replayed and would otherwise be counted twice.
- Rewinding a group's offsets replays its topic. Rewinding `osv-postgres-sink` after truncating the tables rebuilds them from Kafka alone.

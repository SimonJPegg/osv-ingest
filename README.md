# OSV Ingestion Project

Ingests vulnerability data from [osv.dev](https://osv.dev) and gates package pulls on security policy. A learning project, built in small steps. The full plan is in [plan.md](plan.md).

## Goals

1. **Ingestion**: pull vulnerability feeds from osv.dev
2. **Policy management**: define and enforce policy in Rego (OPA)
3. **Observability**: see what ingestion and policy decisions are doing

## How data flows (target)

```mermaid
flowchart LR
    OSV[(OSV bucket)] --> PI[pypi_ingest] --> RAW[[osv.raw.pypi]]
    RAW --> PP[PyPI processor] --> PROC[[osv.processed]] --> S[Postgres sink]
    S --> DB[(advisories tables)]
    PP -->|records it can't handle| DLQ[[osv.dlq]]
    S -->|rows it can't store| DLQ
```

Built so far: `pypi_ingest` → `osv.raw.pypi` (Task 1), the `pypi-processor` service → `osv.processed` with failures on `osv.dlq` (Task 2), and the `postgres-sink` service → the `advisories` tables (Task 3). Nothing reads `osv.dlq` yet (Task 4).

## Running it

```bash
cp .env.example .env            # then put real random values in the two secrets
docker compose up -d --wait     # web, pypi-processor, postgres-sink, postgres, kafka, schema-registry
docker compose run --rm web python manage.py migrate        # run once, not at container start
docker compose run --rm web python manage.py ensure_topics  # topics + schemas; safe to repeat
uv run --env-file .env python src/manage.py pypi_ingest --zip /tmp/pypi_all.zip
docker compose logs -f pypi-processor   # one line per batch of up to 500
docker compose logs -f postgres-sink    # created / updated / unchanged / stale per batch
```

The processor and the sink run all the time. `ensure_topics` must have run before it starts, because producers aren't allowed to register schemas. After changing code, `docker compose up -d --build pypi-processor postgres-sink`.

`pypi_ingest --zip` bootstraps an ecosystem once. A second run is refused, because republishing an old export could overwrite newer data.

Checks, run on the host through uv (Django doesn't read `.env` itself, so `--env-file` loads it first):

```bash
uv run --env-file .env ruff check . && uv run --env-file .env ruff format --check .
uv run --env-file .env pyrefly check
uv run --env-file .env pytest                 # unit tests; needs postgres up
uv run --env-file .env pytest -m integration  # needs the schema registry up
```

Ports on the host: Postgres **5432**, Kafka **9094**, Schema Registry **8081**, web **8000**. Inside compose, services use each other's names instead (`postgres:5432`, `kafka:9092`, `schema-registry:8081`); compose overrides the `.env` values for that.

After changing code, rebuild with `docker compose up -d --build web`.

### Looking inside Kafka

```bash
# messages per partition
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic osv.raw.pypi
# decode one Avro message
docker compose exec schema-registry kafka-avro-console-consumer --bootstrap-server kafka:9092 \
  --topic osv.raw.pypi --from-beginning --max-messages 1 \
  --formatter-property schema.registry.url=http://localhost:8081 --formatter-property print.key=true \
  --formatter-property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer
# how far a consumer group has got (LAG = messages not yet committed)
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group osv-processor-pypi
# replay the raw topic through the processor (stop it first; groups can't be reset while active)
docker compose stop pypi-processor
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --group osv-processor-pypi --topic osv.raw.pypi --reset-offsets --to-earliest --execute
docker compose start pypi-processor
# rebuild the advisory tables from osv.processed (no OSV, no processor)
docker compose stop postgres-sink
docker compose exec postgres psql -U osv -d osv -c "TRUNCATE advisories_advisorysource, advisories_advisory"
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --group osv-postgres-sink --topic osv.processed --reset-offsets --to-earliest --execute
docker compose start postgres-sink
# dead letters: the same avro console consumer, with --topic osv.dlq
# registered schemas and compatibility
curl localhost:8081/subjects
curl localhost:8081/config/osv.raw.pypi-value
```

## What's here

| Path | What it is |
|---|---|
| `src/config/` | The Django *project*: settings, root URLs, health view |
| `src/advisories/` | Django app holding the data: `Advisory`, `AdvisorySource`, and `services.store_advisory()` (the upsert rule) |
| `src/ingestion/` | Django app that moves data: `IngestRun`, zip source, Kafka publishing, the processor and sink loops, dead letters, commands |
| `src/osv_pipeline/` | Plain Python, no Django, no I/O: message models, OSV parsing, `process()`, one module per ecosystem |
| `schemas/` | Avro contract files, one per message type and version. Never edit a released one |
| `tests/` | pytest tests mirroring `src/`; `tests/integration/` needs the compose stack |
| `Dockerfile` | Multi-stage build; gunicorn as a non-root user |
| `docker-compose.yml` | `web`, `pypi-processor`, `postgres-sink` (same image, shared via the `x-app` anchor), `postgres`, `kafka`, `schema-registry` |
| `plan.md` | The ingestion plan, task by task |

## Concepts so far

### Django and containers
- **Project vs app.** A Django *project* is the configuration (`config/`). An *app* is a unit of functionality (models, commands, tasks) plugged into `INSTALLED_APPS`. `ingestion` is the first app.
- **Migrations.** Models describe tables in Python, and a migration is the generated recipe for changing the database to match. `0001_initial.py` holds one `CreateModel`. Migrations run once, never at container start, or every starting container would race to apply them.
- **Management commands.** `manage.py <name>` runs a file in `<app>/management/commands/`. Ours stay thin and call ordinary functions that tests can reach directly.
- **Config from the environment.** `settings.py` reads secrets and addresses from env vars and fails at startup if one is missing.

### Storing advisories (Task 3)
- **Two tables.** `Advisory` holds one row per OSV ID. `AdvisorySource` holds one row per (advisory, ecosystem), with that ecosystem's `modified` and `processor_version`. The PyPI and (later) Maven jobs each update only their own source row.
- **The upsert rule.** An incoming message that is newer than its ecosystem's row (by `modified`, then `processor_version`) is `updated`. An equal one is `unchanged`, which is what makes a replay a no-op. An older one is `stale` and ignored. The shared advisory fields come from the newest copy across ecosystems.
- **`sqlmigrate`** prints the SQL a migration will run: `uv run --env-file .env python src/manage.py sqlmigrate advisories 0001`. It's the quickest way to see what Django has decided for you, such as the extra `_like` index for `LIKE 'prefix%'` searches and `DEFERRABLE` foreign keys.
- **Transactions and savepoints.** Each batch is one transaction (`transaction.atomic()`), with one COMMIT for 500 messages. Each message is a nested `atomic`, which Postgres runs as a *savepoint*: a row the database rejects (for example a value too long for its column) rolls back alone and is dead-lettered, and the rest of the batch still commits.
- **`select_for_update()`** locks the rows it reads until the transaction ends, so two sink instances can't race on the same advisory.
- **Commit order: database, then Kafka.** A crash in between replays the batch, and every message comes back `unchanged`. Task 3's first run showed this for real: 36,384 messages (27,280 records plus 9,104 duplicates from an earlier replay) gave 27,280 created and 9,104 unchanged.
- **`close_old_connections()`.** Django normally tidies database connections at the end of each web request. A long-running loop has no requests, so the sink calls it before each batch, and a restarted Postgres means a reconnect rather than a crash.
- **`jsonb`.** `raw` keeps the original record, so SQL can reach fields we haven't modelled yet: `raw @> '{"affected": [{"package": {"purl": "pkg:pypi/django"}}]}'` finds the 349 advisories naming Django.

### Kafka (what's changed since ZooKeeper days)
- **KRaft.** No ZooKeeper since Kafka 4.0. Brokers elect a controller among themselves (Raft) and keep cluster metadata in an internal log. Our single container is both broker and controller.
- **Listeners and advertised addresses.** A client connects, then Kafka tells it which address to use from then on. Containers need `kafka:9092` and the host needs `localhost:9094`, so there's a listener for each.
- **Topics are created on purpose.** Auto-creation is off, so a typo fails instead of making an uncompacted topic with 7-day retention.
- **Compaction.** `cleanup.policy=compact` keeps at least the latest message per key, so the raw topic stays a full snapshot of every OSV record without growing forever.
- **Keys and partitions.** Messages are keyed by OSV ID. The key's hash picks the partition (we have 3, about 9,100 records each), and the same ID always lands on the same partition, which keeps one record's versions in order.
- **The producer is asynchronous.** `produce()` only queues. Delivery reports arrive via a callback on `poll()`/`flush()`. A run succeeds only when every record is confirmed, otherwise the cursor stays put.
- **Idempotent producer.** `enable.idempotence` lets the broker drop duplicates caused by the producer's own retries. That isn't the same as transactions, which we don't use.
- **Consumer groups and committed offsets.** A consumer joins a group (`osv-processor-pypi`), and Kafka shares the topic's partitions among the group's members. The group's progress is stored in Kafka as a *committed offset* per partition: the next offset to read, one past the last one handled. A restart resumes there. Resetting the offsets to the earliest replays the topic.
- **`auto.offset.reset=earliest`** only applies when a group has no committed offset yet, which is why a new processor starts from the beginning.
- **Stored offsets vs committed offsets.** The consumer remembers, per partition, one past the last message `consume()` gave you (the *stored* offset). `commit()` with no arguments sends those to Kafka (the *committed* offset). Our code only decides *when* to commit. It never works out *which* offsets.
- **At-least-once.** The processor consumes a batch of up to 500, produces the results, flushes, and only then commits. A crash before the commit replays the batch, which may produce duplicates but never loses a record. Compacted topics and idempotent sinks make the duplicates harmless. Committing *before* processing would give at-most-once, where a crash loses records.
- **Batching.** Flushing after every message would mean 27,280 round trips. With one flush per batch the whole PyPI topic took about 5 seconds.
- **Dead-letter queue.** A record that can't be processed (bad JSON, bytes that aren't Avro, a payload under the wrong key) goes to `osv.dlq` with the stage, the error and its cause, where it came from, and its original bytes. Its offset is committed only once the dead letter is confirmed. Without a DLQ such a record is a *poison pill*: it fails, the batch is retried, it fails again, and the partition never moves on. Infrastructure failures are deliberately *not* dead-lettered: an unconfirmed flush or a registry outage crashes the stage, and the restart retries.
- **Graceful shutdown.** `docker stop` sends SIGTERM. The processor finishes the batch in hand, then closes the consumer, which leaves the group straight away instead of waiting for Kafka's session timeout.

### Avro and the Schema Registry
- **Schema Registry** stores every version of each topic's schema (in a Kafka topic, `_schemas`) and rejects incompatible new versions. Each message starts with a magic byte and a 4-byte schema ID, not the whole schema.
- **Subjects.** A topic's value schemas live under the subject `<topic>-value`.
- **`BACKWARD_TRANSITIVE`.** A new schema must be able to read data written with *every* earlier version, not just the last one, because replaying a compacted topic reads all of them.
- **Producers don't register schemas.** `ensure_topics` does. A producer with an unregistered schema fails instead of quietly publishing a new version.
- **Logical types and unions.** `timestamp-micros` is a `long` that libraries convert to a `datetime`. `["null", X]` with `default: null` is an optional field. The null branch must come first for that default to be valid.
- **Pydantic mirrors the `.avsc`.** Tests fail if the two drift apart.
- **`bytes` vs `string`.** A dead letter's original value is Avro `bytes`, because the thing that failed may not be valid UTF-8 or valid Avro. JSON couldn't carry it, which is why the processor tests encode dead letters with the real Avro schema.
- **Schema ID in the bytes.** A dead letter's original value starts with `\x00\x00\x00\x00\x03`: the magic byte, then schema ID 3 (`raw_record/v1`).

## Documented gaps

- No per-record history, so we can't yet reproduce what an advisory said when a decision was made.
- GRADLE's rank and DTLA vs DTSA in Cloudsmith's priority table are unconfirmed: questions for the team.
- `ensure_topics` creates missing topics but doesn't change the config of existing ones.
- A process killed mid-run leaves its `IngestRun` as `running`.
- Dead letters live only in Kafka (30 days) until the sink stores them in Task 4. There's no re-drive command yet.
- The Task 2 demo planted three bad messages (`DEMO-BROKEN-1`, `DEMO-MISKEYED-1`, `DEMO-GARBAGE-1`) on `osv.raw.pypi`. Compaction keeps them, so a replay dead-letters them again.
- Tombstones (a null value, Kafka's "delete this key") aren't treated specially. The processor would dead-letter one.
- The processor has no healthcheck, so `docker compose ps` can't tell "running" from "stuck". Its lag is the signal for now.

## Status

- [x] Django + Postgres in compose; ruff, pyrefly, pytest-django configured
- [x] Task 1: Kafka + Schema Registry, raw PyPI ingest from a local zip
- [x] Task 2: PyPI processor → `osv.processed`, dead letters → `osv.dlq`
- [x] Task 3: Postgres sink: 27,280 advisories, rebuildable from Kafka
- [ ] Task 4: dead letters, issues and runs in the admin
- [ ] Tasks 5–9: identity, affected packages, sync, Celery, Debian

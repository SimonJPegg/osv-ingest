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
```

Built so far: `pypi_ingest` → `osv.raw.pypi` (Task 1).

## Running it

```bash
cp .env.example .env            # then put real random values in the two secrets
docker compose up -d --wait     # web, postgres, kafka, schema-registry
docker compose run --rm web python manage.py migrate        # run once, not at container start
docker compose run --rm web python manage.py ensure_topics  # topics + schemas; safe to repeat
uv run --env-file .env python src/manage.py pypi_ingest --zip /tmp/pypi_all.zip
```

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
# registered schemas and compatibility
curl localhost:8081/subjects
curl localhost:8081/config/osv.raw.pypi-value
```

## What's here

| Path | What it is |
|---|---|
| `src/config/` | The Django *project*: settings, root URLs, health view |
| `src/ingestion/` | Django app that moves data: `IngestRun`, zip source, Kafka publishing, commands |
| `src/osv_pipeline/` | Plain Python, no Django: message models shared by every stage |
| `schemas/` | Avro contract files, one per message type and version. Never edit a released one |
| `tests/` | pytest tests mirroring `src/`; `tests/integration/` needs the compose stack |
| `Dockerfile` | Multi-stage build; gunicorn as a non-root user |
| `docker-compose.yml` | `web`, `postgres`, `kafka`, `schema-registry` |
| `plan.md` | The ingestion plan, task by task |

## Concepts so far

### Django and containers
- **Project vs app.** A Django *project* is the configuration (`config/`). An *app* is a unit of functionality (models, commands, tasks) plugged into `INSTALLED_APPS`. `ingestion` is the first app.
- **Migrations.** Models describe tables in Python, and a migration is the generated recipe for changing the database to match. `0001_initial.py` holds one `CreateModel`. Migrations run once, never at container start, or every starting container would race to apply them.
- **Management commands.** `manage.py <name>` runs a file in `<app>/management/commands/`. Ours stay thin and call ordinary functions that tests can reach directly.
- **Config from the environment.** `settings.py` reads secrets and addresses from env vars and fails at startup if one is missing.

### Kafka (what's changed since ZooKeeper days)
- **KRaft.** No ZooKeeper since Kafka 4.0. Brokers elect a controller among themselves (Raft) and keep cluster metadata in an internal log. Our single container is both broker and controller.
- **Listeners and advertised addresses.** A client connects, then Kafka tells it which address to use from then on. Containers need `kafka:9092` and the host needs `localhost:9094`, so there's a listener for each.
- **Topics are created on purpose.** Auto-creation is off, so a typo fails instead of making an uncompacted topic with 7-day retention.
- **Compaction.** `cleanup.policy=compact` keeps at least the latest message per key, so the raw topic stays a full snapshot of every OSV record without growing forever.
- **Keys and partitions.** Messages are keyed by OSV ID. The key's hash picks the partition (we have 3, about 9,100 records each), and the same ID always lands on the same partition, which keeps one record's versions in order.
- **The producer is asynchronous.** `produce()` only queues. Delivery reports arrive via a callback on `poll()`/`flush()`. A run succeeds only when every record is confirmed, otherwise the cursor stays put.
- **Idempotent producer.** `enable.idempotence` lets the broker drop duplicates caused by the producer's own retries. That isn't the same as transactions, which we don't use.

### Avro and the Schema Registry
- **Schema Registry** stores every version of each topic's schema (in a Kafka topic, `_schemas`) and rejects incompatible new versions. Each message starts with a magic byte and a 4-byte schema ID, not the whole schema.
- **Subjects.** A topic's value schemas live under the subject `<topic>-value`.
- **`BACKWARD_TRANSITIVE`.** A new schema must be able to read data written with *every* earlier version, not just the last one, because replaying a compacted topic reads all of them.
- **Producers don't register schemas.** `ensure_topics` does. A producer with an unregistered schema fails instead of quietly publishing a new version.
- **Logical types and unions.** `timestamp-micros` is a `long` that libraries convert to a `datetime`. `["null", X]` with `default: null` is an optional field. The null branch must come first for that default to be valid.
- **Pydantic mirrors the `.avsc`.** Tests fail if the two drift apart.

## Documented gaps

- No per-record history, so we can't yet reproduce what an advisory said when a decision was made.
- GRADLE's rank and DTLA vs DTSA in Cloudsmith's priority table are unconfirmed: questions for the team.
- `ensure_topics` creates missing topics but doesn't change the config of existing ones.
- A process killed mid-run leaves its `IngestRun` as `running`.

## Status

- [x] Django + Postgres in compose; ruff, pyrefly, pytest-django configured
- [x] Task 1: Kafka + Schema Registry, raw PyPI ingest from a local zip
- [ ] Task 2: PyPI processor → `osv.processed`
- [ ] Tasks 3–9: Postgres sink, issues and admin, identity, affected packages, sync, Celery, Debian

# OSV Ingestion Project

Ingests vulnerability data from [osv.dev](https://osv.dev) and gates package pulls on security policy. A learning project, built in small steps. The full plan is in [plan.md](plan.md).

## Goals

1. **Ingestion**: pull vulnerability feeds from osv.dev
2. **Policy management**: define and enforce policy in Rego (OPA)
3. **Observability**: see what ingestion and policy decisions are doing

## How data flows (target)

```mermaid
flowchart LR
    OSV[(OSV bucket)] -->|all.zip, or changed records| PI[pypi_ingest] --> RAW[[osv.raw.pypi]]
    PI <--> RUN[(IngestRun + cursor)]
    RAW --> PP[PyPI processor] --> PROC[[osv.processed]] --> S[Postgres sink]
    S --> DB[(advisories tables)]
    PP -->|records it can't handle| DLQ[[osv.dlq]]
    PP -->|caveats on records that went through| ISS[[osv.issues]]
    S -->|rows it can't store| DLQ
    ISS --> CH[(ClickHouse ingest_issues)]
    DLQ --> CH
```

Built so far: `pypi_ingest` → `osv.raw.pypi` (Task 1), the `pypi-processor` service → `osv.processed` with failures on `osv.dlq` (Task 2), the `postgres-sink` service → the `advisories` tables (Task 3), and schema checks in the processor that report caveats on `osv.issues`, plus a read-only admin (Task 4). ClickHouse reads `osv.issues` and `osv.dlq` straight from Kafka into one `ingest_issues` table (Task 4b).

## Running it

```bash
cp .env.example .env            # then put real random values in the two secrets
docker compose up -d --wait     # web, pypi-processor, postgres-sink, postgres, kafka, schema-registry, clickhouse
docker compose run --rm web python manage.py migrate        # run once, not at container start
docker compose run --rm web python manage.py ensure_topics  # topics + schemas; safe to repeat
uv run --env-file .env python src/manage.py pypi_ingest             # first time: download OSV's export
uv run --env-file .env python src/manage.py pypi_ingest --sync      # afterwards: only what changed
docker compose logs -f pypi-processor   # one line per batch of up to 500
docker compose logs -f postgres-sink    # created / updated / unchanged / stale per batch
docker compose run --rm web python manage.py createsuperuser   # once, then http://localhost:8000/admin/
```

The processor and the sink run all the time. `ensure_topics` must have run before it starts, because producers aren't allowed to register schemas. After changing code, `docker compose up -d --build pypi-processor postgres-sink`.

The admin shows runs, advisories and their ecosystem slices, and "Ingestion issues", the issues and dead letters from ClickHouse. It's read-only on purpose. Advisories are rebuilt from Kafka and runs are an audit trail.

`pypi_ingest` with no option downloads OSV's export, and `--zip PATH` uses a local copy of one. Both bootstrap an ecosystem once. A second run is refused, because republishing an old export over newer data would regress the compacted raw topic. `pypi_ingest --sync` fetches only what changed since the last successful run, and is refused until a bootstrap has happened.

Checks, run on the host through uv (Django doesn't read `.env` itself, so `--env-file` loads it first):

```bash
uv run --env-file .env ruff check . && uv run --env-file .env ruff format --check .
uv run --env-file .env pyrefly check
uv run --env-file .env pytest                 # unit tests; needs postgres up
uv run --env-file .env pytest -m integration  # needs the schema registry up
```

Ports on the host: Postgres **5432**, Kafka **9094**, Schema Registry **8081**, web **8000**, ClickHouse HTTP **8123** and native **9000**. Inside compose, services use each other's names instead (`postgres:5432`, `kafka:9092`, `schema-registry:8081`); compose overrides the `.env` values for that.

After changing code, rebuild with `docker compose up -d --build web`.

### Looking inside ClickHouse

```bash
# a shell on the issues database (the password is in .env)
docker compose exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -d osv'
# then, for example:
#   SELECT outcome, stage, reason, count() AS issues, uniq(osv_id) AS records
#   FROM ingest_issues GROUP BY outcome, stage, reason ORDER BY outcome, reason;
#   SELECT * FROM kafka_errors;       -- messages it couldn't decode
```

### Reset and reload

Wipes every volume (Postgres, Kafka, ClickHouse) and rebuilds from the zip. The order matters, because producers can't register schemas and ClickHouse's Kafka tables need their topics to exist.

```bash
docker compose down -v
docker compose up -d --wait postgres kafka schema-registry
docker compose run --rm web python manage.py migrate
docker compose run --rm web python manage.py ensure_topics
docker compose up -d --build --wait            # clickhouse, web, processor, sink
uv run --env-file .env python src/manage.py pypi_ingest   # downloads OSV's export; no zip file needed
docker compose run --rm web python manage.py createsuperuser   # the admin user is wiped too
```

The load publishes in about 3 seconds and the sink catches up in about 50. Expect 27,280 advisories, 27,280 sources, 647 withdrawn, 12,182 MAL, and no rows in `ingest_issues`. Schema IDs restart at 1.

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
# dead letters and issues: the same avro console consumer, with --topic osv.dlq or osv.issues
# registered schemas and compatibility
curl localhost:8081/subjects
curl localhost:8081/config/osv.raw.pypi-value
```

## What's here

| Path | What it is |
|---|---|
| `src/config/` | The Django *project*: settings, root URLs, health view, the database router, and the read-only admin mixin shared by both apps |
| `src/advisories/` | Django app holding the data: `Advisory`, `AdvisorySource`, their admin, and `services.store_advisory()` (the upsert rule) |
| `src/ingestion/` | Django app that moves data: `IngestRun`, zip source, Kafka publishing, the processor and sink loops, dead letters, issues, the OSV schema loader, commands |
| `src/policies/` | Django app for Task 6: the `Policy` model and its admin, the OPA client (`opa.py`), `rego.py` (header and line-number helpers), `services.py` (validate a draft, reconcile OPA with Postgres), and the `sync_policies` command |
| `src/osv_pipeline/` | Plain Python, no Django, no I/O: message models, OSV parsing, `process()`, schema validation, one module per ecosystem |
| `schemas/` | Avro contract files, one per message type and version. Never edit a released one. `schemas/osv/` holds the 25 released OSV JSON Schema versions |
| `tests/` | pytest tests mirroring `src/`; `tests/integration/` needs the compose stack |
| `Dockerfile` | Multi-stage build; gunicorn as a non-root user |
| `docker-compose.yml` | `web`, `pypi-processor`, `postgres-sink`, `celery-worker`, `celery-beat` (same image, shared via the `x-app` anchor), `postgres`, `kafka`, `schema-registry`, `clickhouse`, `redis`, `opa` (on its own internal network) |
| `clickhouse/init.sql` | The ClickHouse tables and views. Run once on first start, create-if-missing only |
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

### Finding records by ID and package (Task 5)
- **Keys.** A record answers to its own ID, its `aliases` and its `upstream` IDs. `related` is only a link. `advisories/lookup.py` returns every record whose keys include the one you ask for. It looks one level deep: a record that shares a CVE with a match, but never lists the ID you asked for, isn't followed. In the PyPI data that misses 87 of 18,053 alias pairs.
- **CVEs aren't records here.** The PyPI feed has no `CVE-` records. CVEs appear only as aliases on GHSA, PYSEC and MAL records. That's why "a CVE was added later" means a record gained an alias, not that a new record arrived.
- **Rank.** `advisories/identity.py` holds the source ranking we were given: MAL 1, GHSA 2, PYSEC/RUSTSEC/GO/NPM 3, OSV 4, DEBIAN-CVE/UBUNTU-CVE 5, CVE 6, the distro advisories 7, CGA/GSD 8. Lowest wins, and an unknown source ranks 9. Rank isn't in the Kafka message. It's our judgement, so it's computed when you ask, and changing it needs no replay.
- **GIN index.** A normal index has one entry per row. A GIN (generalised inverted) index has one entry per *element* of an array or jsonb value, pointing at every row that holds it, like the index at the back of a book. That's what makes "which rows contain this alias" fast. On the 27,281-row table the lookup went from a sequential scan (269 ms) to a bitmap OR of three indexes (0.17 ms). Writes cost a little more, which suits a table that is read far more than it is written.
- **Affected packages.** `advisories/affected.py` reads a record's `affected` list into frozen models: package name (PEP 503 normalised), PURL, exact `versions`, and ranges as ordered events (`introduced`, `fixed`, `last_affected`, `limit`). Only the asked-for ecosystem is kept, and `Debian:12` counts as `Debian`. It runs on the stored `raw` JSON at query time, so there are no extra tables yet. Over all 27,280 records it finds 32,478 PyPI entries (26,567 `ECOSYSTEM` ranges, 1,593 `GIT` ranges) and 21 with neither versions nor ranges. A wrongly shaped entry raises `MalformedAffectedError`, never a bare `AttributeError`.
- **Version matching.** `advisories/matching.py` answers "does this entry cover this version?" with PEP 440, through the `packaging` library. A version is affected if it is listed exactly (`1.0` equals `1.0.0`, `1.0.post1` is another release) or sits inside an `ECOSYSTEM` range. A range is a list of events sorted by version: `introduced` starts a span (inclusive), `fixed` and `limit` end it (exclusive), `last_affected` ends it (inclusive), and one range can hold several spans. `introduced == fixed` is an empty range, not an infinite one. `GIT` ranges never match, because a commit hash says nothing about a PyPI version. Pre-releases compare as the data states them: `2.2a1` is the first affected Django 2.2.
- **Bad versions.** A version you ask about that isn't PEP 440 raises `InvalidVersionError`, which the API turns into a 400. The feed has some too: 2,870 of 1.48 million listed versions and 53 of 53,954 range events (for example `0.9-doduo` and `7.2.0-12.1`). A listed one is skipped, because no valid input can equal it. A range holding an unreadable event never matches. That fails open for those ranges, and it's a decision you can reverse.
- **Groups and the primary record.** Records about one vulnerability are grouped by the rule we were given (`advisories/identity.py: group_keys`): by CVE, else by GHSA, else by the record's own ID. A record naming several CVEs joins each CVE's group, and the groups aren't merged. Inside a group the primary record is the lowest rank, then the alphabetically lowest ID, taken only from records that apply to the package version. The displayed ID is the CVE when the group has one, and the primary record's ID otherwise. This is separate from the lookup in `lookup.py`, which answers "which records mention this ID" from the ID itself, its aliases and its upstream IDs.
- **Package to vulnerabilities.** `advisories/packages.py: pypi_vulnerabilities(name, version)` is the whole read path: reject a bad version, normalise the name, find candidate records with one indexed query, keep the ones whose entries cover the version, then group and pick primaries. The candidate query is a `@>` containment test on `raw->'affected'`, served by a third GIN index with the `jsonb_path_ops` operator class (smaller and faster than the default, and containment is all we use). On the real table it went from a sequential scan (159 ms) to a bitmap index scan (5.4 ms). End to end, django 3.0.6 returns 25 groups in about 50 ms and 3.0.7 returns 23: `CVE-2020-13596` and `CVE-2020-13254` drop out because 3.0.7 is their fix. Withdrawn records are excluded, which is why `MAL-2026-21795` returns nothing.
- **The API.** Two read-only lookup endpoints under `/api/v1/lookup/`, open to anyone (no authentication, set explicitly in `REST_FRAMEWORK`). Open them in a browser for DRF's browsable page, or use `curl`.
  - `GET /api/v1/lookup/packages/pypi/<name>/<version>/` returns the vulnerabilities affecting that version, one per group. Each has the primary record (source, rank, severity label and CVSS vectors, references, and the ranges that matched) and every other record in the group. A fixed version returns an empty list with a 200. A version that isn't PEP 440 is a 400.
  - `GET /api/v1/lookup/advisories/<id>/` returns every record that goes by that ID (a CVE, GHSA, PYSEC or MAL ID), best first, the primary, and the distinct packages they affect. Withdrawn records are listed but never primary. An unknown ID is a 404.
  - A stored record we can't read is a 500, never an empty answer. A security check that says "clear" because it couldn't read something is worse than one that fails.
  - Severity is whatever the record carries. GHSA has a label (`MODERATE`, not CVSS's `MEDIUM`) and usually CVSS vectors. PYSEC has vectors only. MAL has neither. We don't compute a CVSS score from a vector.
  - Serializers here only shape output. Each field is listed explicitly, so a new field in the domain model never leaks into the API by accident.
  - Try it: `curl localhost:8000/api/v1/lookup/packages/pypi/django/3.0.6/` (rebuild first with `docker compose up -d --build web`).
- **PEP 503.** Python package names are case-insensitive and treat `-`, `_` and `.` as the same. `Zope.Interface` and `zope-interface` are one package. The `packaging` library's `canonicalize_name` does the work.
- **System checks.** `manage.py migrate` runs Django's checks first, and pytest doesn't. A GIN index needs `django.contrib.postgres` in `INSTALLED_APPS`, and only `migrate` noticed. A test now runs the checks.

### OPA (Task 6a)
- **What OPA is.** A server that holds policies in memory. You `PUT` Rego text to `/v1/policies/<id>`, then `POST` an input document to `/v1/data/<package path>` and read the result. It keeps no state of its own: restart it and it's empty, so we reload it from Postgres before every check.
- **Rego rule bodies.** A policy defines a `deny` set. Each member is a reason. An empty set means nothing is denied.
- **Undefined is not false.** In Rego a rule whose conditions fail produces no value ("undefined"), not `false`. A *runtime error* inside a rule is also quietly undefined unless the query asks for `strict-builtin-errors=true`. Without it, a policy dividing by zero would read as "no denials". `OpaClient.deny` always asks for strict errors, and the error fails the check.
- **Capabilities.** Rego can call `http.send`, so a policy author can make OPA send requests. OPA can restrict built-ins with a capabilities file, but only in `opa build`, `check` and `eval`, not in `opa run --server`. We checked: the server happily ran `http.send` against our `web` container. So OPA sits on an `internal: true` network shared only with `web`. It can't reach the internet, Postgres or Kafka, and Docker doesn't publish its port to the host. It can still call `web`. (If you later want the restriction enforced, `opa capabilities --current` prints a capabilities file you can edit, and `opa check --capabilities <file> <policy.rego>` refuses a policy that calls a removed built-in. Nothing in this project uses it.)
- **Looking at OPA by hand.** There's no host port, so use `docker compose exec web python` with `urllib`. The integration test starts its own OPA container instead.
- **Injected HTTP client.** `OpaClient` takes an `httpx.Client`, so unit tests pass one built on `httpx.MockTransport` (a function standing in for the network). Errors are explicit: unreachable or non-2xx is `OpaUnavailableError`, a 400 on install is `RegoCompileError` with line numbers, a 500 on a query is `OpaEvaluationError`.

### Download and sync (Task 7)
- **The change feed.** OSV publishes `PyPI/modified_id.csv`: one `<timestamp>,<id>` line per record, newest first, about 27,000 lines (1.2 MB). Timestamps have nanoseconds; Python keeps microseconds, which is what the records' own `modified` holds.
- **The stop rule.** `changed_since` reads lines until the first one strictly older than the last successful run's `cursor_after`, then stops, so a sync never reads the old part of the feed. A line equal to the cursor is kept, because fetching one record twice is harmless and missing one is not. Our first real sync found 34 lines at or after the cursor, and the second found only the tie.
- **Cursor and failures.** A record that can't be fetched becomes a `fetch_error` issue on `osv.issues` and the run continues. If the cursor then moved past it, the next sync would never list it again. So the cursor stops one microsecond before the oldest failure and never moves backwards. The next sync refetches the failed record and everything newer, which is harmless because the pipeline is idempotent. The run is marked succeeded, and its `error` field lists what was skipped. A malformed feed line becomes a `feed_line_malformed` issue and doesn't move the cursor.
- **What fails a run.** Not being able to read the feed, an unconfirmed Kafka delivery (records or issues), or an export that downloads short or isn't a valid zip. A failed run has no cursor, so the next run ignores it.
- **Untrusted input.** IDs in the feed become URL paths, so a line whose ID isn't made of letters, digits and `._:-` is rejected as malformed, and the ID is URL-escaped again before it is used.
- **Download is a bootstrap.** It streams `all.zip` (38.7 MB, about 1.3 s here) to a temp file, checks it against `Content-Length`, reads it with the same code as `--zip`, and deletes it. The run's `source` is the URL, not a temp path. It has the same baseline guard as `--zip`.
- **One HTTP client, injected.** `OsvSource` wraps an `httpx.Client` with explicit timeouts, like `OpaClient`, so tests use `httpx.MockTransport`. `OSV_BASE_URL` and `OSV_TIMEOUT_SECONDS` are settings.
- **Sequential fetching.** One request per changed record. That is fine for dozens or hundreds. A long catch-up would want a few threads, and I'd measure first.

### Scheduled sync with Celery (Task 8)
- **Three new services.** `redis` (the broker), `celery-worker` (runs tasks) and `celery-beat` (a clock that sends one task every 5 minutes). Beat doesn't run anything itself. It puts a message on a Redis list, and the worker takes it off and runs `ingestion.tasks.sync_ecosystem("PyPI")`, which is the same sync as `pypi_ingest --sync`.
- **Redis is only the queue.** Nothing reads task results, because the `IngestRun` table is the record of what happened, so the result backend is disabled. If Redis loses its data, the next beat tick sends the task again. The serializer is JSON only, so a task message can never carry a pickled object.
- **The schedule is in `settings.CELERY_BEAT_SCHEDULE`.** It's code, so a change is reviewed like any other. `django-celery-beat`, which stores the schedule in the database so it can be edited in the admin, was installed and unused, so I removed it.
- **The lock.** Before syncing, the task asks Postgres for an advisory lock named after the ecosystem (`pg_try_advisory_lock`). A scheduled run that finds it held logs "skipped" and exits with no run row. `pypi_ingest --sync` takes the same lock and refuses with a clear message instead. The case it exists for: the first sync after a long gap can take longer than 5 minutes, and without the lock the next tick would start a second copy and fetch everything twice. A session-level advisory lock is released by Postgres when the process's connection ends, so a crash can't leave it stuck.
- **No retries in the task.** The sync runs again 5 minutes later, so the next tick is the retry. A failed run leaves a failed `IngestRun` row and a logged traceback.
- **Exceptions and Celery.** Our exceptions put their message in `__init__` and take no arguments, so they can't be unpickled from their `args`. Celery wraps them (`UnpickleableExceptionWrapper`) and says `raised unexpected: ...`. The log still names the original class and message.
- **Watching it.** `docker compose logs -f celery-beat celery-worker`, and the "Ingest runs" list in the admin: a new `sync` row appears every 5 minutes. Run `celery -A config inspect ping` inside the worker to check it's alive.
- **Demo: a CVE added later.** A GHSA record gains a CVE alias after we've stored it. Nothing recomputes groups: lookups read the stored aliases at query time, so the new alias just starts working.
  1. `curl localhost:8000/api/v1/lookup/advisories/CVE-9999-0001/` is a 404.
  2. Publish a copy of `GHSA-2m34-jcjv-45xf` with a later `modified` and the extra alias, as if OSV had sent it. The script reads the stored record and publishes through the same code the ingest uses:
     ```python
     import json
     from datetime import UTC, datetime
     from advisories.models import Advisory
     from ingestion.avro import avro_serialiser, load_schema, registry_client
     from ingestion.kafka import make_producer, raw_topic
     from ingestion.publish import publish_records
     from osv_pipeline.messages import RawRecord

     raw = dict(Advisory.objects.get(osv_id="GHSA-2m34-jcjv-45xf").raw)
     now = datetime.now(UTC)
     raw["modified"] = now.isoformat().replace("+00:00", "Z")
     raw["aliases"] = [*raw["aliases"], "CVE-9999-0001"]
     record = RawRecord(
         osv_id=raw["id"],
         ecosystem="PyPI",
         modified=now,
         fetched_at=now,
         source="manual:demo",
         ingest_run_id=None,
         payload=json.dumps(raw),
     )
     serialise = avro_serialiser(
         registry_client(), load_schema("raw_record/v1"), raw_topic("PyPI")
     )
     print(
         publish_records(
             [record],
             producer=make_producer("demo"),
             topic=raw_topic("PyPI"),
             serialise=serialise,
         )
     )
     ```
     Save it as `/tmp/add_alias.py`, then `docker compose cp /tmp/add_alias.py web:/tmp/ && docker compose exec web python manage.py shell -c "exec(open('/tmp/add_alias.py').read())"`.
  3. A few seconds later the processor and sink have applied it (the sink logs one `updated`), and the same `curl` returns 200 with the GHSA record. `GET /api/v1/policy/advisories/CVE-9999-0001/` lists both `CVE-2020-13596` and `CVE-9999-0001`: the record now belongs to two groups.
  4. The Advisories list in the admin shows the row's `updated_at`, which is when we last wrote it.
  - **Undo it by publishing the true record again with a later `modified`** (the same script with the alias removed). Publishing the original upstream copy doesn't work: its `modified` is older than the one we now hold, so the upsert rule calls it stale. The stored `modified` ends up as the time of the revert. That is the price of a demo that edits stored data.
- **A real change.** The beat log and the Ingest runs list show it too: in the first hour, the scheduled syncs published 1, 3, 0 and 1 records as OSV changed things upstream. The run that published 0 listed nothing at all, not even the record at the cursor that every other run re-fetches. I can't tell from our side whether the feed was briefly different at that moment. It lost nothing, because the cursor didn't move.


### Policies in the admin (Task 6b)
- **A policy is a row.** `Policy` has a slug `name`, a description, the Rego `body`, an `enabled` flag and `updated_at`. Postgres is the source of truth. OPA holds a copy that we can rebuild at any time.
- **The body is rules only.** The system puts `package policies.<name>` on the first line before sending it to OPA. Authors can't choose or collide on a package, and a body with its own `package` line is rejected. The name is fixed once saved, because it is the package path and OPA's policy ID (`policies/<name>`).
- **Line numbers.** The header is exactly one line, so OPA's row N is the author's row N-1. `rego.adjust_errors` shifts them. An error on the header itself shows without a line.
- **Validation compiles the draft in OPA.** OPA has no dry run, so a draft is installed as `scratch/<name>` under `package scratch.<name>`, then removed. A compile error shows on the body field as `line 2: ...`. If OPA is unreachable the save is refused ("can't validate"), so nothing unvalidated is stored.
- **Install on commit.** The admin calls `transaction.on_commit` after saving, deleting or bulk-deleting, then runs `reconcile`. If the transaction rolled back, OPA never heard about it. If the push fails, the row stays saved and the admin shows a warning.
- **Reconcile.** It lists OPA's policies, compares their text with what Postgres would generate for every enabled policy, pushes the ones that differ or are missing, and deletes extras under `policies/`. Running it twice changes nothing. OPA forgets everything when it restarts, so `docker compose run --rm web python manage.py sync_policies` brings it back.
- **Why a row edit in the shell isn't pushed.** The push lives in the admin, because the warning message needs the request. Anything that writes rows some other way is picked up by the reconcile that runs before every check in 6c.
- **Seeds.** A data migration creates `block_malware` and `block_severe`, enabled. `get_or_create` means a re-run never overwrites an edit, and the migration doesn't call OPA. `block_severe` reads only the severity label (HIGH or CRITICAL), so a PYSEC record with a high CVSS vector but no label is not blocked.
- **Forms strip whitespace.** Text saved through the admin loses its trailing newline. Reconcile compares exact text, so that stays consistent.

### Policy checks (Task 6c)
- **Lookup gives facts, policy gives verdicts.** The lookup routes never mention policy. The policy routes build their input from the same domain objects the lookup uses (`VulnerabilityGroup`), not from a serialised lookup response, so the data flows lookup, input builder, OPA, verdict.
- **Three routes** under `/api/v1/policy/`, open like the lookup routes:
  - `GET packages/pypi/<name>/<version>/`: would this version be blocked, and which policy says so. A dry run, always 200 when it can answer.
  - `POST packages/` with `{"packages": [{"ecosystem": "PyPI", "name": "...", "version": "..."}]}`: the same for 1 to 100 packages, with a summary (`total`, `blocked`, `errors`, `by_policy`). An invalid version or an ecosystem other than PyPI becomes an `error` entry for that item and the rest are still checked. A malformed body, an empty list or more than 100 items is a 400.
  - `GET advisories/<id>/`: which policies fire on the vulnerabilities behind an ID. There is no package, so `input.package` is `null`, and each group's primary is the best live record. Withdrawn records are ignored. An unknown ID is a 404.
- **What a policy sees.** `input.package` (`ecosystem`, `name`, `version`, or `null`) and `input.vulnerabilities[*]`, each with `id` (the CVE when the group has one), `group`, `primary` and `records`. A record has `id`, `source`, `rank`, `modified`, `summary`, `severity` (`label`, `vectors`), `references` and `matched`. `vulnerabilities` is always a list, empty for a clean package.
- **`matched` is trimmed.** It holds only the ranges that contained the version and the listed versions equal to it. The feed lists up to thousands of versions per record, which made django 3.0.6 a 210 KB response. It is now about 100 KB. The rest is each primary record appearing twice, as `primary` and inside `records`.
- **Reconcile before every check.** One reconcile per request, then one `deny` call per enabled policy. OPA forgets everything when it restarts, and a missing policy would read as "no denials". Stopping and starting OPA while the API ran showed it: 503 while down, 200 straight after, with no manual step.
- **Failure is never an allow.** OPA unreachable is a 503. An enabled policy that doesn't compile, or one that errors while running, is a 500 whose detail names the policy (`policy block_low does not compile`) and nothing more. The compile errors go to the log, not to an open API. A record we can't read is a 500 too. No enabled policies at all means nothing is blocked, which is what an empty rule set says.
- **Reasons are the author's.** Each member of a policy's `deny` set is returned as written, so a policy can include any keys it likes.
- **Try it.** `curl localhost:8000/api/v1/policy/packages/pypi/django/3.0.6/` is blocked by `block_severe` (10 reasons, each a CVE and the GHSA record behind it). `curl localhost:8000/api/v1/policy/packages/pypi/nhmpy/2.4.6/` is blocked by `block_malware` with the MAL record. `django` 3.0.7 is still blocked, by other CRITICAL records. After changing code, `docker compose up -d --build web`.

### Impact preview (Task 6e)
- **What it answers.** "If I saved this policy, which stored advisories would it block?" Click "Preview impact" on the policy edit page and the draft body is run over every live advisory. The table shows up to 100: the advisory (the CVE when it has one), its primary record and source, the severity label, the packages it names (first three, then a count), and the reasons.
- **The unit is a vulnerability group.** Records are grouped the way the advisory check groups them (CVE, else GHSA, else own ID), and each group is evaluated once with `package: null`. A policy that reads `input.package` can never match here, and the panel says so. The seeded policies only read vulnerabilities, so they work.
- **It runs on the server, with strict errors.** The draft is installed under a unique scratch name (`scratch.impact_<random>`), queried with strict errors and removed, so a runtime error fails the preview instead of showing an empty table. The error names the advisory whose input triggered it (a 422). Nothing is stored and nothing is enforced.
- **Speed.** Building the catalog (26,633 live records into 19,466 groups) takes about 3.5 s. Each evaluation is about 0.8 ms. The scan stops at 100 hits, so a common rule finishes fast (`block_severe` found 100 in 222 groups, 4.0 s end to end) and a rare one scans more (`block_malware` needed 7,334 groups, 9.6 s). A rule that matches nothing scans all 19,466, which took 18.5 s.
- **Time limit.** Evaluation gets 20 s (`POLICY_IMPACT_SECONDS`). Past that you get the table so far, marked as stopped at the time limit with how many advisories were not checked. Gunicorn kills a worker at 30 s, so the limit plus the catalog build has to stay under that.
- **What "100" means.** When it stops at 100 the summary says "there may be more". It doesn't count past the cap, because that would mean scanning everything for every click.
- **Strict errors are narrower than they sound.** `1 / count(input.package.name)` is not an error here. With `package: null` the reference is undefined, so the rule is quietly undefined and nothing is blocked. A real runtime error needs defined arguments, for example `1 / (count(input.vulnerabilities) - 1)`.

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

### Data quality and issues (Task 4)
- **Two kinds of schema.** Avro describes our own messages. The OSV JSON Schema describes the records OSV sends us. They check different things and never overlap.
- **Valid, precise, identifiable.** That's how OSV's [data quality page](https://google.github.io/osv.dev/data_quality.html) splits it. We check *valid*. *Precise* needs the registry or version parsing (is `fixed` after `introduced`, does the package exist). That's later work.
- **We measured first.** All 27,280 PyPI records pass their declared schema. Zero findings. OSV validates on import, so the check is a tripwire for later feeds and bad days, not a cleaner for today's data.
- **A finding is an issue, not a rejection.** The feed mixes schema versions 1.7.3 to 1.9.3, and the schema forbids unknown properties. Rejecting would drop real advisories. The record goes through to `osv.processed` and a note goes to `osv.issues`.
- **Ecosystem checks.** A processor can carry checks of its own. PyPI's flags a package name that isn't PEP 503 normalised (`non_normalised_package_name`), because the read side finds records by exact name. It's an issue and not a rejection, like `schema_invalid`, and it doesn't change `osv.processed`, so the processor's version stays at 1. Existing records are only checked when the raw topic is replayed.
- **One issue per record.** `reason` is `schema_invalid`, with the first error's JSON path and message and "(and N more)". Counts are of records, not errors.
- **Which schema.** The one the record declares. No `schema_version` means 1.0.0, which is what the OSV spec says. A version we don't hold is flagged `unknown_schema_version` and checked against the closest older one. All 25 released versions are vendored, 1.0.0 to 1.9.3.
- **Dead letter or issue?** A `modified` of `"yesterday"` is a dead letter, because the processor can't read it. A `modified` ending `+00:00` instead of `Z` is an issue. The processor reads it fine and the schema objects.
- **The same rule, one more output.** The processor writes `osv.processed`, `osv.issues` and `osv.dlq` in one flush, then commits. An issue that can't be encoded dead-letters the whole record, so nothing is half-sent.
- **The schema reads the `id` too.** It only allows known prefixes, so a made-up ID such as `DEMO-SCHEMA-1` (the record planted for the Task 4 demo) is flagged for that as well as for any extra property.

### ClickHouse (Task 4b)
- **State in Postgres, events in ClickHouse.** Advisories and the ingest cursor have to be right, and they change in place. That's Postgres. Issues and dead letters are append-only facts you count over time. That's ClickHouse, which is built to scan and aggregate them. `IngestRun` stays in Postgres because it holds the cursor.
- **The Kafka engine is a consumer, not storage.** A table with `ENGINE = Kafka` reads a topic. A materialized view moves each batch it reads into a normal `MergeTree` table. No service of ours reads these topics.
- **Avro straight from the registry.** `kafka_format = 'AvroConfluent'` plus the registry URL. ClickHouse reads the schema ID in each message and fetches the schema. `timestamp-micros` becomes `DateTime64(6)` and `["null", X]` becomes `Nullable(X)`. Fields the table doesn't list, like a dead letter's original bytes, are skipped.
- **One table, two topics.** An issue is an `accepted` record with a caveat. A dead letter is a `rejected` one. They stay two Kafka topics because the payloads differ, and join into `ingest_issues` with an `outcome` column. A dead letter's `reason` is its error type.
- **Bad messages don't stall it.** In `stream` error mode a message ClickHouse can't decode becomes a row in `kafka_errors`, with its position, the error and the raw bytes. The consumer carries on to the next one.
- **`''` and `NULL`.** Text columns use an empty string for "unknown", which is ClickHouse's idiom. Numbers that can be absent are `Nullable`, because 0 is a real partition and a real offset.
- **Duplicates are allowed.** Replaying the raw topic produces the issues again, and that's correct: it noticed again. Each row keeps the Kafka topic, partition and offset it came from, so you can tell. `uniq(osv_id)` counts records, `count()` counts issues.
- **Committed offsets.** The consumer groups `osv-clickhouse-issues` and `osv-clickhouse-dlq` live in Kafka like any other. Restarting ClickHouse resumes from them. It doesn't re-read.
- **`init.sql` creates, never alters.** It's mounted into the image's init directory and runs once, on an empty data volume. Change a table by hand. That's the same deal as `ensure_topics`.

### Django over ClickHouse (Task 4b)
- **Two databases.** `DATABASES` has `default` (Postgres) and `clickhouse`. A database router (`config/routers.py`) sends any `ClickhouseModel` to ClickHouse and everything else to Postgres.
- **Native protocol.** The backend talks to port 9000 through `clickhouse-driver`. Our tests and the Kafka-engine check use HTTP on 8123. Same server, two doors.
- **Unmanaged models.** `managed = False` tells Django the table exists and isn't its to create, alter or drop. `init.sql` owns it, because it also holds the Kafka-engine tables and views, which migrations can't express.
- **The primary key lie.** Django wants one key column and `ingest_issues` has none. A row is really `(kafka_topic, kafka_partition, kafka_offset)`, but the admin refuses composite keys outright. So `kafka_offset` is declared the key. It isn't unique, so nothing may look a row up by it, and the list has no links to detail pages.
- **Testing it.** pytest-django creates a throwaway `test_osv` database on the real server. The test makes the real `ingest_issues` table in it from `init.sql`, then inserts rows through the ORM. A plain unit test checks the model's columns against `init.sql`, like the Pydantic and Avro drift test.

### The admin and static files (Task 4)
- **Why the admin was unstyled.** `runserver` serves `/static/` itself. Gunicorn doesn't. The CSS was a 404.
- **Whitenoise.** Middleware that serves `STATIC_ROOT`. `collectstatic` copies every app's static files there, and the Dockerfile runs it at build time. The dummy settings values it needs are set on that one `RUN`, not as `ENV`, so they never reach the image.
- **Read-only admin.** Django asks `has_add_permission`, `has_change_permission` and `has_delete_permission` before it draws a button. `ReadOnlyAdminMixin` answers no to all three, even for a superuser. With no change permission the detail page is view-only and a hand-made POST gets a 403. The mixin goes *first* in the bases, so Python finds its methods before `ModelAdmin`'s.
- **No N+1.** `list_select_related` on the sources list means one JOIN, not a query per row. A test checks that 1 row and 11 rows cost the same number of queries.
- **Prefix search.** `search_fields = ("^osv_id",)` becomes `LIKE 'GHSA-2m%'`, which the `_like` index serves. A plain contains-search would scan every row.

## Documented gaps

- No per-record history, so we can't yet reproduce what an advisory said when a decision was made.
- GRADLE's rank and DTLA vs DTSA in the priority table we were given are unconfirmed: questions for the team.
- `ensure_topics` creates missing topics but doesn't change the config of existing ones.
- A process killed mid-run leaves its `IngestRun` as `running`.
- Dead letters and issues are in ClickHouse, but their original bytes live only in Kafka (30 days). There's no re-drive, because the failures are data quality, not retries.
- Sink batch counters (created, updated, unchanged, stale) are in the log lines only. There's no `sink_batches` table.
- `clickhouse/init.sql` only creates. Changing a table means applying the SQL by hand, and there's no migration tool for ClickHouse.
- Data-quality findings from the PyPI measurement are in `plan.md`'s gaps. MAL records have no severity, 157 records carry other ecosystems' entries, and range shapes vary.
- Tombstones (a null value, Kafka's "delete this key") aren't treated specially. The processor would dead-letter one.
- OPA runs on an isolated network, but a policy can still call `web` with `http.send`, and `opa.runtime()` works (its environment holds nothing secret). Capabilities can't be enforced on the server.
- OPA has no healthcheck (distroless image). A down OPA shows as a 503 from the policy endpoints.
- The processor has no healthcheck, so `docker compose ps` can't tell "running" from "stuck". Its lag is the signal for now.

## Status

- [x] Django + Postgres in compose; ruff, pyrefly, pytest-django configured
- [x] Task 1: Kafka + Schema Registry, raw PyPI ingest from a local zip
- [x] Task 2: PyPI processor → `osv.processed`, dead letters → `osv.dlq`
- [x] Task 3: Postgres sink: 27,280 advisories, rebuildable from Kafka
- [x] Task 4: schema validation, issues on `osv.issues`, read-only admin
- [x] Task 4b: ClickHouse reads `osv.issues` and `osv.dlq` into one `ingest_issues` table
- [x] Task 5: lookup API (package to advisories, ID to packages, authority at read time)
- [ ] Task 6: policies in Rego, edited in the admin, applied by OPA (6a OPA client, 6b policy admin, 6c policy routes, 6e impact preview done)
- [x] Task 7: download and incremental sync
- [x] Task 8: Celery schedule, and a record changing under us
- [ ] Task 9: metrics and dashboards (Prometheus, Grafana)
- [ ] Task 10: docs

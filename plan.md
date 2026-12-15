# Implementation Plan: OSV ingestion pipeline

## Problem statement
Ingest OSV advisories through Kafka, with one ingest job per ecosystem: PyPI now, Debian at the end of this plan, Maven and others later. Each job publishes exactly what OSV sent to its own raw topic. A processor for that ecosystem applies the shared logic plus its own rules and publishes to a single `osv.processed` topic. Sinks read only `osv.processed`. Postgres is the first sink, and ClickHouse comes later. Messages are Avro, with a Schema Registry enforcing safe evolution. This session covers ingestion only. The data must support this week's goal: hitting an endpoint and having a pull blocked by a CVE or MAL record, with an explanation of which record blocked it, its source and its severity.

## Requirements
- **Per-ecosystem jobs.** `pypi_ingest` does a bulk bootstrap from a zip and an incremental sync from `modified_id.csv` plus `<id>.json`, publishing to `osv.raw.pypi`. Bulk is a management command run through compose. Sync runs on Celery beat every 5 minutes. The cursor lives in Postgres (`IngestRun`) and advances only when a run succeeds.
- **Topics.** `osv.raw.<ecosystem>` and `osv.processed` are compacted. `osv.issues` (14 days) and `osv.dlq` (30 days) use time-based retention. ClickHouse keeps the permanent copy of both, as one `ingest_issues` table (Task 4b). 3 partitions and a single broker locally. Keys are plain strings: the OSV ID on raw topics, `<ecosystem>/<osv_id>` on `osv.processed`.
- **Avro.**
  - The raw value is an envelope: OSV ID, ecosystem, `modified`, fetched time, source, and the original JSON as a string. The processed, issue and dead-letter values are fully modelled.
  - `.avsc` files in the repo are the contract, and every past version is kept. Subjects use `BACKWARD_TRANSITIVE` compatibility, because compacted topics get replayed across all past versions. Every new field has a default. Open-ended values (reason codes, range types, link kinds, event kinds) are strings, never Avro enums.
  - Pydantic is the in-code model, and tests keep it and the `.avsc` in sync.
- **Processor.** Pure Python with no database. The shared logic computes:
  - The source prefix, keeping `DEBIAN-CVE` and `UBUNTU-CVE` whole.
  - The rank, from Cloudsmith's table: 1 MAL; 2 GHSA; 3 PYSEC/RUSTSEC/GO/NPM; 4 OSV; 5 DEBIAN-CVE/UBUNTU-CVE; 6 CVE; 7 DSA/DLA/DTSA/RHSA/RHBA/RHEA/USN/LSN; 8 CGA/GSD. DTSA is at 7 as the likely meaning of the doc's "DTLA". Unknown prefixes rank lowest and raise an issue.
  - The group keys: every CVE from the ID, `aliases` and `upstream`; else GHSA; else the record's own ID. A multi-CVE record joins several groups.

  - **Schema validation.** Each record is validated against the official OSV JSON Schema for its declared `schema_version` (1.0.0 if absent), as the OSV data-quality guidance expects. A failure is an `osv.issues` row with reason `schema_invalid` and the JSON path, and the record still goes through: the feed mixes schema versions and the schema forbids unknown properties, so rejecting would drop real advisories. A version we have no schema for gives `unknown_schema_version` and is validated against the newest older schema we have. A record without a readable `id` and `modified` is still dead-lettered, as before.

  Each processor emits only its own ecosystem's affected entries: base ecosystem before the colon, so `Debian:12` counts as `Debian`. Each entry has parsed and canonicalised PURL parts, `versions`, ranges with ordered events (`introduced`, `fixed`, `last_affected`, `limit`) and optional severity vectors. Entries for other ecosystems are counted as out of scope, not raised as issues. Each processor stamps its own integer `processor_version`.
- **Sink.**
  - Each ecosystem's view of an advisory gets an `AdvisorySource` row (advisory, ecosystem, `modified`, `processor_version`). An ecosystem's affected rows are replaced only when its incoming `(modified, processor_version)` is newer.
  - Advisory-level fields come from the newest `modified` seen across ecosystems.
  - Withdrawn records are kept. A message the sink can't decode or write is dead-lettered.
- **Metrics.** `IngestRun` per fetch run (fetched, published and out-of-scope counts, cursor), an `ingest_issues` row in ClickHouse per issue: either a caveat on a record that went through (`accepted`) or a dead letter (`rejected`). Issue reasons: `schema_invalid`, `unknown_schema_version`, `unknown_prefix`, `no_purl`, `invalid_purl`, `fetch_error`, `feed_line_malformed`; a dead letter's reason is its error type. Sink batch counters (created, updated, unchanged, stale) stay in the log lines. Runs and advisories are visible in the Django admin, and issues are queried in ClickHouse.
- **Republish guard.** `--zip` only bootstraps an ecosystem with no baseline. A downloaded bulk load counts as a rebuild. Bulk and sync for one ecosystem never overlap, enforced by a Postgres advisory lock.
- **Dead-letter queue (added in Task 2).** One `osv.dlq` topic for every stage. A dead letter carries the stage, error type, message and cause, source topic/partition/offset, the original key and value bytes verbatim, OSV ID and ecosystem when known, and the time. A message's offset is committed only once it is confirmed on its output topic or on `osv.dlq`. Per-record failures (undecodable bytes, bad JSON, id/key mismatch, unencodable output) are dead-lettered; infrastructure failures (unconfirmed flush, broker errors, registry outages) are not, and crash the stage to be retried. Data-quality caveats on records that did go through stay on `osv.issues`.
- **Delivery.** At-least-once with idempotent consumers. Offsets are committed only after the producer flushes or the database commits. No Kafka transactions.
- **Documented gap.** There's no per-record history, so we can't yet reproduce past decisions. We'll come back to it.

## Background
- Feed profiles:
  - **PyPI**: 27,280 records (MAL 12,182, PYSEC 8,029, GHSA 7,057, OSV 12); 6 entries without a PURL (all GitHub Actions); 5,886 versions-only entries, mostly malware; 647 withdrawn.
  - **Maven**: 7,354 records (GHSA 7,320, GRADLE 32, MAL 2); no missing PURLs.
  - **Debian**: 80,728 records (DEBIAN-CVE 68,273, DSA 6,780, DLA 5,178, CVE 290, DTSA 207); 79,793 records use `upstream` and only 24 have aliases; 218,698 of 218,701 PURLs carry qualifiers; 3 entries without a PURL; 1,998 withdrawn.
  - The PyPI zip also contains Maven, NuGet, npm and other entries, which is why processed messages are sliced by ecosystem.
- The bucket serves single records at `https://osv-vulnerabilities.storage.googleapis.com/<ecosystem>/<id>.json` (verified), plus `<ecosystem>/all.zip` and `<ecosystem>/modified_id.csv` (newest first, `<timestamp>,<id>` per line).
- From the user's notes (`~/Documents/Notes/knowledge/tech/security/vulnerabilities/` and `~/Documents/Notes/knowledge/work/cloudsmith/`): a later `modified` wins; alias recomputation bumps `modified`; withdrawals are only visible in exports and the change feed; never treat a distro record's aliases as its upstream CVE.
- Timestamps have nanoseconds and Python's datetime stops at microseconds, so the sync stops on lines strictly older than the cursor and re-processes ties. `processor_version` is an integer so it compares numerically.
- `confluent-kafka` replaces `kafka-python`, because it has the Avro serialiser and the Schema Registry client.

## Proposed solution

```mermaid
flowchart LR
    subgraph fetch["Fetch"]
        OSV[(OSV bucket)]
        BEAT[Celery beat]
        ING["ecosystem ingest<br/>bulk command / sync task"]
    end

    subgraph kafka["Kafka"]
        RAW[["osv.raw.&lt;ecosystem&gt;"]]
        PROC[[osv.processed<br/>key: ecosystem/osv_id]]
        ISS[[osv.issues]]
        DLQ[[osv.dlq]]
    end

    PROCR["ecosystem processor"]

    subgraph pg["Postgres"]
        RUN[(IngestRun + cursor)]
        ADV[(advisories tables)]
    end

    subgraph ch["ClickHouse"]
        CHD[(ingest_issues)]
    end

    OSV --> ING
    BEAT --> ING
    ING <--> RUN
    ING --> RAW

    RAW --> PROCR
    PROCR --> PROC
    PROCR --> ISS
    PROCR --> DLQ

    PROC --> S[Postgres sink]
    S --> ADV
    S --> DLQ

    ISS --> CHS[Kafka engine]
    DLQ --> CHS
    CHS --> CHD
    PROC -.later.-> CHD
```

Ecosystems: PyPI is built (`pypi_ingest`, PyPI processor, `osv.raw.pypi`). Debian follows in Task 9 with the same shape (`debian_ingest`, Debian processor, `osv.raw.debian`). Each ecosystem has its own ingest job, raw topic and processor. They share `osv.processed`, `osv.issues`, `osv.dlq` and the sink.

Notes on the diagram:

- `<-->` on `IngestRun`: the ingest job reads the last cursor and writes the new one.
- ClickHouse's Kafka engine reads both `osv.issues` and `osv.dlq` into one `ingest_issues` table, with an `outcome` column (`accepted` or `rejected`). The topics stay separate because their payloads differ: a dead letter carries the original bytes and source position, an issue is a small note. Nobody re-drives dead letters; they are data-quality failures.
- ClickHouse's Kafka engine is the consumer, so no service of ours reads those topics. The sink's batch counters are in the log lines only.
- Every topic's value schema is registered in the Schema Registry by `ensure_topics`. Producers never register schemas.
- Built so far: ingest, processor, sink, schema validation, `osv.issues` and the ClickHouse tables, all for PyPI (Tasks 1 to 4b). Celery beat and Debian are not built yet.

| Unit | Holds | Rule |
|---|---|---|
| `schemas/` | `.avsc` per message type, one file per version (`raw_record/v1.avsc`, `processed_advisory/v1..v3.avsc`, `dead_letter/v1.avsc`, `ingest_issue/v1.avsc`) | The contract. Every new field has a default |
| `src/osv_pipeline/` | OSV input models, message models, `identity.py`, `purls.py`, shared processing, `ecosystems/pypi.py` (later `debian.py`) | Plain Python. No Django, no I/O |
| `src/advisories/` (Django app) | `Advisory`, `AdvisorySource`, `AdvisoryLink`, `GroupMembership`, `AffectedPackage`, `AffectedRange`, `Severity`, admin | Read by this week's matching |
| `src/ingestion/` (Django app) | `IngestRun`, fetch sources, Kafka loops, Avro serialisation, sink, management commands, Celery tasks, admin | Depends on the other two, never the reverse |

Errors: specific exceptions with plain-literal messages (`RecordParseError`, `FeedDownloadError`, `RecordFetchError`, `NoBaselineError`, `MessageDeserialisationError`). The pure core raises them. Each stage turns a per-record failure into an issue and carries on. A failure of a whole run marks the run failed and leaves the cursor alone.

Kafka loops take their consumer and producer as parameters (Protocols), so tests can pass fakes. Tests against a real broker and registry run only behind an `integration` pytest marker. Test fixtures are small hand-picked OSV JSON records stored next to the tests: the Django GHSA-2m34-jcjv-45xf, a versions-only MAL record, a multi-CVE GHSA, a withdrawn record, a GitHub Actions entry with no PURL, a GRADLE record, and later the Debian DEBIAN-CVE-2021-44228 and a DSA.

## Task breakdown

Every task ends with ruff, pyrefly and pytest passing, README (concepts covered) and AGENTS.md updated, and a suggested commit message. Stop after each task for the user.

### Task 1: Kafka foundations and raw PyPI ingest from a local zip
- **Objective:** `pypi_ingest --zip PATH` puts every PyPI record on `osv.raw.pypi` as Avro.
- **Guidance:**
  - First check that `confluent-kafka` installs on Python 3.14. If there's no wheel, present the options (build against `librdkafka` in the Dockerfile, or drop the image to Python 3.13) and let the user choose.
  - Swap `kafka-python` for `confluent-kafka[avro,schemaregistry]`. Add `pydantic` and `loguru`. Bound all pins, including the existing lower-only ones (Boy Scout, agreed).
  - Add KRaft Kafka and Schema Registry (pinned images, healthchecks) to compose. Kafka gets two listeners, one for containers and one for the host. Explain why.
  - `ensure_topics` management command: create `osv.raw.pypi` (compact), `osv.processed` (compact) and `osv.issues` (delete, time-based retention), each with 3 partitions, and set `BACKWARD_TRANSITIVE` on the subjects.
  - Write `schemas/raw_record/v1.avsc` and a frozen Pydantic envelope.
  - Minimal `IngestRun` model (ecosystem, mode, status, started/finished, fetched, published, `cursor_after` = newest `modified` seen) with a migration.
  - The command flushes the producer before marking the run succeeded, and refuses `--zip` if a baseline exists.
  - Remove the ECS references from README, AGENTS.md and the Dockerfile.
- **Tests:**
  - The envelope round-trips through fastavro against the `.avsc`.
  - With a fake producer: the publish loop's keys and counts, flush before success, a failed flush marks the run failed with no cursor, and `--zip` refused when a baseline exists.
  - Integration marker: the schema registers.
- **Demo:** load `/tmp/pypi_all.zip`. Count about 27,280 messages on the topic, read one with the registry image's Avro console consumer, and look at the registered schema through the registry's REST API.

### Task 2: PyPI processor to `osv.processed`, with the DLQ (done)
- **Objective:** a long-running `pypi-processor` compose service turns raw messages into processed schema v1.
- **Guidance:**
  - Write `processed_advisory/v1.avsc` with the top-level fields (OSV ID, ecosystem, `modified`, `published`, `withdrawn`, summary, details, `schema_version`, `processor_version`, plus `payload`, the original JSON, which the sink needs) and its Pydantic mirror.
  - `process()` is pure and raises `RecordParseError`.
  - The loop reads `osv.raw.pypi` in its own consumer group and publishes with key `PyPI/<osv_id>`. It flushes, then commits offsets.
  - Write `dead_letter/v1.avsc` and create `osv.dlq`. Per-record failures are dead-lettered in the same batch, and offsets are committed only after both outputs flush.
- **Tests:** parsing fixtures (the Django GHSA, a nanosecond `modified`, a withdrawn record, a missing `id`); with fakes, offsets commit only after a successful flush, a crash before the commit reprocesses the message, and each per-record failure lands on `osv.dlq` with its original bytes.
- **Demo:** the service drains the raw topic. Read a processed message with the console consumer. Plant bad messages and read their dead letters. Restart the service and see that it resumes from its committed offset.

### Task 3: Postgres sink (done)
- **Objective:** a `postgres-sink` service stores processed advisories.
- **Guidance:**
  - Add `Advisory` (unique `osv_id`, top-level fields, `raw`) and `AdvisorySource` (advisory, ecosystem, `modified`, `processor_version`) with a migration.
  - The sink reads `osv.processed` in batches, one transaction per batch, applying the `AdvisorySource` rule and the newest-`modified` rule for advisory-level fields. As built: shared fields are overwritten when this ecosystem's slice is created or updated **and** its `modified` is ≥ the advisory's, so a processor version bump at the same `modified` still applies. Each message is a savepoint; `DataError`/`IntegrityError` dead-letter that message alone. It commits offsets after the database commit. A message it can't decode or write is dead-lettered (stage `postgres-sink`), reusing `ingestion/dlq.py` and `ingestion/loop.py`.
- **Tests:** created, unchanged on a replay, updated when newer, ignored when older, and updated on a higher `processor_version` alone. Two ecosystems for the same OSV ID give one `Advisory` and two `AdvisorySource` rows. A crash between the database commit and the offset commit reprocesses without duplicating rows. The withdrawn timestamp is stored.
- **Demo:** about 27,280 advisories in `psql`. Empty the tables, reset the sink's consumer group with Kafka's CLI, and watch the data return without touching OSV or the processor. Read the migration together.

### Task 4: Schema validation, issues on Kafka and the admin (done)
- **Objective:** the processor reports data-quality caveats as issues on Kafka, and runs and advisories are visible in the Django admin.
- **Guidance:**
  - Write `ingest_issue/v1.avsc` (OSV ID, ecosystem, stage, reason as a string, detail, time, nullable run ID) and register it for `osv.issues`. Schema validation (below) is its first producer, then Tasks 5 and 6.
  - **Schema validation in the PyPI processor.**
    - Vendor the OSV schema files under `schemas/osv/<version>/schema.json`, taken from the `ossf/osv-schema` tag of the same name (`validation/schema.json`). Vendor every released version, 1.0.0 to 1.9.3 (25 files; upstream has no 1.7.1), not only the 7 the PyPI feed declares. 1.0.0 is what the spec assumes for a record with no `schema_version`. Keep old versions, as with `.avsc` files.
    - Add `jsonschema` as a pinned dependency. Validators are built once per version.
    - `osv_pipeline` stays free of I/O: `jobs.py` loads the schema files and passes validators in, as it does for the Avro codecs. A pure `validate_schema(payload, validators)` returns findings, and `process()` stays pure.
    - The processor gains a third output, `osv.issues`, using the same flush-then-commit batch as `osv.processed` and `osv.dlq`.
    - Baseline from the measurement pass: all 27,280 PyPI records are valid under their declared version, so a real run produces no issues. The planted records in the demo are the only source.
  - Admin for `IngestRun`, `Advisory` and `AdvisorySource`, with filters by status, ecosystem and source.
  - Add whitenoise and `STATIC_ROOT`. `collectstatic` runs in the Dockerfile with build-only dummy env values, because settings refuses to start without them. The user creates a superuser.
  - There is no Postgres table for issues or dead letters. They go to ClickHouse in Task 4b.
- **Tests:** a record with an extra property, and one whose `modified` ends `+00:00` instead of `Z`, each give a `schema_invalid` issue and still reach `osv.processed` (a `modified` the processor can't read at all is a dead letter, not an issue); a dead-lettered record gets no issue; an unconfirmed issue blocks the commit; an issue that can't be encoded dead-letters its record; each vendored schema validates a fixture for its version; a missing `schema_version` uses 1.0.0; an unknown version gives `unknown_schema_version`; the issue message round-trips through `ingest_issue/v1`.
- **Demo:** browse advisories and runs in the admin. Plant a record that breaks the schema (an unknown property) and read its issue with the console consumer on `osv.issues`.
- **As built:** `ProcessorCodecs` gained `check_schema` and `write_issue`, and `BatchOutcome` gained `issues`. `ingestion/issues.py` mirrors `dlq.py`. The processor's `osv.processed` output didn't change, so no version bump. The demo record `DEMO-SCHEMA-1` also reached Postgres.

### Task 4b: ClickHouse for issues and dead letters (done)
- **Objective:** one place to ask "what went wrong, where and how often", across issues and dead letters.
- **Guidance:**
  - A pinned `clickhouse` compose service, with `clickhouse/init.sql` mounted into its init directory. Every statement is `CREATE ... IF NOT EXISTS`, so it also runs by hand. It creates, never alters.
  - The Kafka engine reads `osv.issues` and `osv.dlq` as Avro through the registry (verified first). Materialized views write both into one `ingest_issues` table: time, `outcome` (`accepted` for an issue, `rejected` for a dead letter), stage, reason (the issue's reason, or the dead letter's error type), detail, OSV ID, ecosystem, nullable run ID, the dead letter's source topic, partition and offset, and the Kafka position each row was read from. Dead letters keep their source position and not the original bytes: those stay in Kafka for 30 days.
  - Stream error mode: a message ClickHouse can't decode goes to a `kafka_errors` table with its position, the error and the raw bytes. The consumer carries on.
  - No `sink_batches` table. "How many dead letters, by stage and error" is a `count()` over the `rejected` rows, which was the metric you wanted. Batch counters stay in the log lines.
  - Replays aren't deduplicated: plain `MergeTree`. Issues are events, so replaying the raw topic legitimately produces them again. The Kafka position on each row lets duplicates be told apart, and `uniq(osv_id)` counts records.
  - **Admin over ClickHouse (added after a spike).** `django-clickhouse-backend` 2.0 gives Django a second database, `clickhouse`, over the native protocol (port 9000). A router sends `ClickhouseModel` subclasses there. `IngestionIssue` is an unmanaged model (`managed = False`) over `ingest_issues`, so `init.sql` stays the owner of the table. A read-only `ModelAdmin` gives filters on outcome, stage, reason and ecosystem, and search on OSV ID prefix. Django's admin rejects composite primary keys, so `kafka_offset` is declared the key and detail pages are switched off (`list_display_links = None`).
- **Tests:** a live test runs the real `init.sql` in a throwaway database against throwaway topics. An issue and a dead letter land with the right `outcome`, reason and positions; a dead letter's missing fields become empty text and `NULL`; original bytes aren't stored; a message that isn't Avro lands in `kafka_errors` and the good message behind it still arrives.
- **Demo:** count issues by `outcome`, stage and reason. The three `DEMO-*` dead letters from Task 2 appear as `rejected`, and the planted schema-breaking record as `accepted` with `schema_invalid`. Restart ClickHouse and the count doesn't change, because the consumer group resumes from its committed offsets.
- **Admin tests:** a unit test checks the model's columns and nullability against `init.sql`, with no ClickHouse needed. Integration tests use pytest-django's throwaway `test_osv` database, create the real `ingest_issues` DDL in it, and check list, filter, search, no add, no change links, and a flat query count.
- **As built:** image `clickhouse/clickhouse-server:26.11.20.21`, user `osv`, password from `.env`, HTTP on host port 8123. Consumer groups `osv-clickhouse-issues` and `osv-clickhouse-dlq`.

### Task 5: Identity, as schema v2
- **Objective:** answer "which records describe CVE-X, and how authoritative is each?" while evolving the schema safely.
- **Guidance:**
  - `identity.py` gets `source_prefix`, `priority_rank` (the table built inside the function, not a global) and `group_keys`.
  - `processed_advisory/v2.avsc` adds links (value and kind as strings: alias, upstream or related), group keys, prefix and rank, all with defaults. An unknown prefix produces an `unknown_prefix` issue.
  - Add the `AdvisoryLink` and `GroupMembership` tables (indexed on value and key). The sink replaces child rows in the batch transaction. Bump the PyPI `processor_version`.
- **Tests:**
  - Parametrised prefix and rank cases (GHSA, PYSEC, MAL, DEBIAN-CVE, DTSA, GRADLE, garbage).
  - Group keys for single-CVE, seven-CVE, GHSA-only, own-ID and upstream-only records.
  - Data written with v1 reads under v2, checked offline with fastavro schema resolution.
  - Integration: the registry accepts v2.
- **Demo:**
  - Replay `osv.raw.pypi` by resetting the processor's consumer group, then query the `CVE-2020-13596` group: the GHSA and PYSEC records with their ranks.
  - Try a breaking change, such as a new field with no default, and watch the registry reject it.

### Task 6: Affected packages, ranges and severity, as schema v3
- **Objective:** store what each advisory affects, sliced by ecosystem.
- **Guidance:**
  - Add `packageurl-python`. `purls.py` parses and canonicalises a PURL into type, namespace, name and sorted qualifiers, plus a canonical string without the version.
  - `processed_advisory/v3.avsc` adds affected entries (PURL parts, qualifiers as a map, `versions`, ranges with ordered event records as kind/value strings, repo) and severities, all with defaults.
  - The PyPI processor keeps only entries whose base ecosystem is PyPI and counts the rest as out of scope. A missing PURL raises `no_purl` and a bad one `invalid_purl`.
  - Add `AffectedPackage` (indexed on type, namespace and name), `AffectedRange` and `Severity`, scoped per `AdvisorySource`. Bump `processor_version`.
  - Check in the real zips whether a multi-ecosystem record appears in several of them.
- **Tests:** the Django ranges in order; the MAL versions-only entry; the GitHub Actions entry without a PURL; `last_affected` and `limit`; a bad PURL; NuGet entries in the PyPI zip counted, not stored; v1 and v2 data read under v3.
- **Demo:** count the advisories affecting `pkg:pypi/django`, see the out-of-scope count on the run, and look at the 6 `no_purl` issues.

### Task 7: Download and incremental sync
- **Objective:** no local files needed, and later runs fetch only what changed.
- **Guidance:**
  - Add `httpx` with explicit timeouts and an injected client.
  - `pypi_ingest` with no `--zip` downloads `PyPI/all.zip` to a temp file; that's a rebuild.
  - `pypi_ingest --sync` reads `PyPI/modified_id.csv` with a pure `changed_since()` that stops on lines strictly older than the last successful run's `cursor_after`. It fetches each changed `<id>.json` and publishes it.
  - With no baseline it raises `NoBaselineError`. A failed single record becomes `fetch_error`, and a malformed line `feed_line_malformed`. A failed change-feed fetch fails the run.
- **Tests** (`httpx.MockTransport`): a successful download; HTTP 500, timeout and a truncated zip each give a failed run with no cursor; the stop rule; ties at the cursor; an empty feed; a malformed line; no baseline; one record 404s while the rest succeed.
- **Demo:** after the bulk load, a sync publishes only the records changed since this morning's export, each traceable from run to advisory in the admin.

### Task 8: Celery schedule
- **Objective:** the PyPI sync runs itself every 5 minutes, safely.
- **Guidance:**
  - Add Redis, a Celery worker and beat to compose, plus `config/celery.py`. Broker and backend URLs come from env, with the JSON serialiser only.
  - The `sync_ecosystem(ecosystem)` shared task calls the same sync function, with the schedule in settings.
  - A Postgres advisory lock (`pg_try_advisory_lock`) per ecosystem is shared with the bulk command. A sync that finds it held logs a skip and exits.
  - Transient `httpx` errors retry automatically with backoff and jitter.
  - Remove the unused `django-celery-beat` unless the user wants schedules editable in the admin. Ask.
- **Tests** (eager mode): the task calls the sync; a held lock means a skip with no run row; a transient error retries; a permanent error fails without retrying.
- **Demo:** new `IngestRun` rows appear every 5 minutes with no manual action.

### Task 9: Debian ingest job
- **Objective:** a second ecosystem, proving per-ecosystem jobs and cross-ecosystem grouping.
- **Guidance:**
  - Add `debian_ingest` (bulk and sync to `osv.raw.debian`, created by `ensure_topics`) and a Debian processor (`upstream` grouping, `distro`/`arch` qualifiers, `Debian:N` ecosystems) as a new compose service.
  - Time each stage on 80,728 records. Baseline from Task 3: the sink stores about 550 messages/s, one row at a time. If the sink is the bottleneck, batch its child writes with `bulk_create` and one query per batch for the stored `(modified, processor_version)` values.
  - Add Debian to the beat schedule.
  - Drop the redundant `advisories_advisorysource.advisory_id` index (`db_index=False` on the FK): the `(advisory_id, ecosystem)` unique constraint already serves it.
- **Tests:** Debian fixtures (upstream-only grouping, qualifiers, release-scoped entries); the Debian processor's own versioning; a query-count assertion that stays flat if we batch.
- **Demo:** the `CVE-2021-44228` (Log4Shell) group returns the Maven GHSA-jfh8-c2jp-5v3q record alongside the `DEBIAN-CVE` record and any DSA or DLA records. Each shows its source ecosystem, rank and `AdvisorySource`. That's the explanation data for this week's blocked pull.

## Documented gaps (README and AGENTS.md)
- No per-record history, so we can't yet reproduce past decisions. We'll revisit.
- GRADLE's rank and DTLA vs DTSA are unconfirmed. These are questions for the Cloudsmith team.
- A new OSV schema release needs a new vendored directory by hand. Until then, records declaring it get an `unknown_schema_version` issue and are checked against the newest schema we hold.
- Data-quality findings from a measurement pass over the PyPI feed, not yet handled (matching is later work):
  - MAL records carry no severity (12,156 of 12,182), so a blocked pull's severity must come from policy.
  - 157 records have `affected` entries for other ecosystems alongside PyPI ones. Matching must filter on `package.ecosystem`.
  - Range shapes vary: `fixed`, `last_affected` only (1,490), no end at all (6,595, mostly MAL), `versions` list with no ranges (5,857), and `GIT` ranges (1,545) that can't match a PyPI version.
  - 11 PYSEC records have neither ranges nor versions, and `PYSEC-2024-258` has `introduced == fixed`.
- `IngestionIssue`'s primary key is a lie: `kafka_offset` isn't unique across partitions and topics. Nothing may look a row up by pk, and the admin has no detail pages.
- Dead letters aren't re-driven: they're data-quality failures, not retries. Until Task 4b they live only in Kafka (30 days). After it, their original bytes still live only in Kafka.
- Affected entries for ecosystems without a job (Maven, NuGet and others) are counted but not stored until that job exists.
- A process killed mid-run leaves its `IngestRun` marked `running`.

## Later this week (not this plan)
PEP 440 matching, primary-record selection (Cloudsmith priority, then the alphabetically lowest ID, from records that apply to the package), a DRF pull endpoint returning a 403 with the group key, primary record, source, severity and references, then Rego/OPA policy.

## Boy Scout suggestions
- Bound the existing lower-only pins in `pyproject.toml` in Task 1 (agreed as part of Task 1).
- The user could add the GRADLE and DTSA questions to `~/Documents/Notes/knowledge/work/cloudsmith/team_questions.md`. Suggest it; don't edit their notes.

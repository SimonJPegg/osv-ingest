# Implementation Plan: OSV ingestion and policy checks

## Problem statement
Ingest OSV advisories through Kafka, one ingest job per ecosystem. PyPI is the only ecosystem in this plan. Each job publishes exactly what OSV sent to its own raw topic. A processor applies the shared logic plus its own rules and publishes to a single `osv.processed` topic. Sinks read only `osv.processed`. Postgres is the first sink. Messages are Avro, with a Schema Registry enforcing safe evolution.

On top of that data, the system answers four questions:

1. Which advisories affect this package version, and which package versions does this ID affect?
2. Would this package be blocked by policy, and which policy blocks it?
3. Is the data fresh? Records change upstream (a CVE gets added to a GHSA later), so a schedule keeps them current.
4. Is the system healthy? Lag, failures, freshness and response times are on a dashboard.

The end goal: hit an endpoint and see a package blocked by a CVE or MAL record, with an explanation (record, source, severity). When the project is finished, the README and `docs/` read as a how-to for building this system.

## Requirements
- **Per-ecosystem jobs.** `pypi_ingest` does a bulk bootstrap from a zip and an incremental sync from `modified_id.csv` plus `<id>.json`, publishing to `osv.raw.pypi`. Bulk is a management command run through compose. Sync runs on Celery beat every 5 minutes. The cursor lives in Postgres (`IngestRun`) and advances only when a run succeeds.
- **Topics.** `osv.raw.<ecosystem>` and `osv.processed` are compacted. `osv.issues` (14 days) and `osv.dlq` (30 days) use time-based retention. ClickHouse keeps the permanent copy of both, as one `ingest_issues` table (Task 4b). 3 partitions and a single broker locally. Keys are plain strings: the OSV ID on raw topics, `<ecosystem>/<osv_id>` on `osv.processed`.
- **Avro.**
  - The raw value is an envelope: OSV ID, ecosystem, `modified`, fetched time, source, and the original JSON as a string. The processed, issue and dead-letter values are fully modelled.
  - `.avsc` files in the repo are the contract, and every past version is kept. Subjects use `BACKWARD_TRANSITIVE` compatibility, because compacted topics get replayed across all past versions. Every new field has a default. Open-ended values (reason codes and the like) are strings, never Avro enums.
  - Pydantic is the in-code model, and tests keep it and the `.avsc` in sync.
- **Processor.** Pure Python with no database. It parses each record, validates it against the OSV schema, and emits the top-level fields plus the original JSON. Each processor stamps its own integer `processor_version`. Identity (grouping and authority) is not computed here: it is a read-side concern (below).
  - **Schema validation.** Each record is validated against the official OSV JSON Schema for its declared `schema_version` (1.0.0 if absent), as the OSV data-quality guidance expects. A failure is an `osv.issues` row with reason `schema_invalid` and the JSON path, and the record still goes through: the feed mixes schema versions and the schema forbids unknown properties, so rejecting would drop real advisories. A version we have no schema for gives `unknown_schema_version` and is validated against the newest older schema we have. A record without a readable `id` and `modified` is still dead-lettered.
  - **Ecosystem checks.** A `ProcessorSpec` can carry extra checks whose findings also become issues. The PyPI processor flags package names that aren't PEP 503 normalised (`non_normalised_package_name`), because the read side matches stored names exactly.
- **Sink.**
  - Each ecosystem's view of an advisory gets an `AdvisorySource` row (advisory, ecosystem, `modified`, `processor_version`). Advisory-level fields come from the newest `modified` seen across ecosystems.
  - Withdrawn records are kept. A message the sink can't decode or write is dead-lettered.
- **Read side** (`advisories` app, computed at query time from `Advisory.raw`).
  - **Group.** Every record has a set of keys: its own ID, its `aliases` and its `upstream` IDs. `related` is a link only. Looking up X returns the records whose keys include X. The match is one level deep: records that share a CVE with a match, but don't list X themselves, aren't followed. In the PyPI data 87 of 18,053 alias pairs (0.5%) are one-sided. A multi-CVE record belongs to each of its CVEs' groups.
  - **Authority.** Each record's source prefix (`DEBIAN-CVE` and `UBUNTU-CVE` kept whole) maps to a rank from the given table, lowest wins: 1 MAL; 2 GHSA; 3 PYSEC/RUSTSEC/GO/NPM; 4 OSV; 5 DEBIAN-CVE/UBUNTU-CVE; 6 CVE; 7 DSA/DLA/DTLA/RHSA/RHBA/RHEA/USN/LSN; 8 CGA/GSD. The table is used as written, so `DTLA` stays and `DTSA` is unknown until the team confirms. Unknown prefixes (GRADLE, DTSA) rank 9, below every known one. Ranks are one global table. Equal ranks tie-break on the alphabetically lowest ID, within the same ecosystem.
  - **Why read time.** Rank is our judgement, so changing it needs a code change and no replay. A new alias on an existing record changes the group the moment the sink stores it.
  - **Primary record.** For a package version, the primary record is the lowest-ranked record in the group that applies to it, excluding withdrawn records.
  - **Matching.** PyPI names are normalised (PEP 503). Versions are compared with PEP 440. Entries for other ecosystems inside a PyPI record are ignored, and `GIT` ranges can't match a PyPI version.
- **Policies.** Rego policies live in Postgres, are edited in the admin, and are evaluated by OPA, a stateless service. A policy is a Rego rule body with a `deny` set: the system adds the `package policies.<name>` line. A check returns a verdict per policy and the reasons. OPA is reconciled with Postgres before every check, and OPA being unreachable is an error, never an allow. OPA sits on an isolated compose network (no internet, no Postgres or Kafka), since an admin writes the Rego and the server can't restrict built-ins. Routes: `lookup/` for facts and `policy/` for verdicts.
- **Metrics.** Prometheus scrapes the web app, the processor, the sink, Celery and a Kafka exporter. Grafana shows dashboards provisioned from files in the repo, and reads ClickHouse for issue counts. Key metrics: consumer lag per group, throughput, dead letters and issues by stage and reason, seconds since the last successful sync per ecosystem, and request rate, errors and latency percentiles per endpoint. Labels never carry OSV IDs. `IngestRun` stays in Postgres and the admin.
- **Republish guard.** `--zip` only bootstraps an ecosystem with no baseline. A downloaded bulk load counts as a rebuild. Bulk and sync for one ecosystem never overlap, enforced by a Postgres advisory lock.
- **Dead-letter queue (added in Task 2).** One `osv.dlq` topic for every stage. A dead letter carries the stage, error type, message and cause, source topic/partition/offset, the original key and value bytes verbatim, OSV ID and ecosystem when known, and the time. A message's offset is committed only once it is confirmed on its output topic or on `osv.dlq`. Per-record failures (undecodable bytes, bad JSON, id/key mismatch, unencodable output) are dead-lettered. Infrastructure failures (unconfirmed flush, broker errors, registry outages) are not, and crash the stage to be retried. Data-quality caveats on records that did go through stay on `osv.issues`.
- **Delivery.** At-least-once with idempotent consumers. Offsets are committed only after the producer flushes or the database commits. No Kafka transactions.
- **Docs.** The README is an explainer and an index. Pages under `docs/` cover the components, the concepts, the ETL flow and sequence diagrams. Each task updates its page as it lands, and the last task consolidates them. No ADRs: this is a how-to, not a decision log.
- **Out of scope.** Authentication on the API, other ecosystems (Maven and Debian may come later), per-record history.

## Background
- Feed profiles (Maven and Debian are deferred, kept for later):
  - **PyPI**: 27,280 records (MAL 12,182, PYSEC 8,029, GHSA 7,057, OSV 12); 6 entries without a PURL (all GitHub Actions); 5,886 versions-only entries, mostly malware; 647 withdrawn.
  - **Maven**: 7,354 records (GHSA 7,320, GRADLE 32, MAL 2); no missing PURLs.
  - **Debian**: 80,728 records (DEBIAN-CVE 68,273, DSA 6,780, DLA 5,178, CVE 290, DTSA 207); 79,793 records use `upstream` and only 24 have aliases; 218,698 of 218,701 PURLs carry qualifiers; 3 entries without a PURL; 1,998 withdrawn.
  - The PyPI zip also contains Maven, NuGet, npm and other entries, which is why processed messages are sliced by ecosystem.
- The bucket serves single records at `https://osv-vulnerabilities.storage.googleapis.com/<ecosystem>/<id>.json` (verified), plus `<ecosystem>/all.zip` and `<ecosystem>/modified_id.csv` (newest first, `<timestamp>,<id>` per line).
- From the user's notes (`~/Documents/Notes/knowledge/tech/security/vulnerabilities/` and the user's work notes): a later `modified` wins; alias recomputation bumps `modified`; withdrawals are only visible in exports and the change feed; never treat a distro record's aliases as its upstream CVE.
- Timestamps have nanoseconds and Python's datetime stops at microseconds, so the sync stops on lines strictly older than the cursor and re-processes ties. `processor_version` is an integer so it compares numerically.
- `confluent-kafka` replaces `kafka-python`, because it has the Avro serialiser and the Schema Registry client.

## Proposed solution

```mermaid
flowchart LR

  subgraph fetch["Fetch"]
    OSV[(OSV bucket)]
  end


  subgraph django["Django"]
    BEAT[Celery beat]
    ING["pypi ingest<br/>bulk command / sync task"]
    PROCR["pypi processor"]
    API["Lookup API<br/>package to advisories<br/>ID to packages"]
    CHECK["Policy endpoints<br/>package, batch, advisory"]
    S[Postgres sink]
  end

  subgraph kafka["Kafka"]
    RAW[["osv.raw.pypi"]]
    PROC[[osv.processed]]
    ISS[[osv.issues]]
    DLQ[[osv.dlq]]
  end

  subgraph pg["Postgres"]
    RUN[(IngestRun + cursor)]
    ADV[(advisories tables)]
    POL[(policies)]
  end

  subgraph ch["ClickHouse"]
    CHS[Kafka engine]
    CHD[(ingest_issues)]
    CHH[(advisory_history)]
  end

  subgraph opa["OPA"]
    EVAL[evaluate]
  end

  subgraph obs["Observability (planned)"]
    PROM[Prometheus]
    GRAF[Grafana]
  end

  OSV --> ING
  BEAT --> ING
  ING <--> RUN
  ING --> RAW

  RAW --> PROCR
  PROCR --> PROC
  PROCR --> ISS
  PROCR --> DLQ

  PROC --> S
  S --> ADV

  ISS --> CHS
  DLQ --> CHS
  CHS --> CHD

  PROC --> CHS
  CHS --> CHH

  ADV --> API
  API --> CHECK
  POL --> EVAL
    CHECK --> EVAL

    PROCR -.metrics.-> PROM
    S -.metrics.-> PROM
    API -.metrics.-> PROM
    PROM --> GRAF
    CHD --> GRAF
```

Notes on the diagram:

- `<-->` on `IngestRun`: the ingest job reads the last cursor and writes the new one.
- ClickHouse's Kafka engine reads both `osv.issues` and `osv.dlq` into one `ingest_issues` table, with an `outcome` column (`accepted` or `rejected`). The topics stay separate because their payloads differ: a dead letter carries the original bytes and source position, an issue is a small note. Nobody re-drives dead letters. They are data-quality failures.
- The same Kafka engine also reads `osv.processed` into `advisory_history`: one row per version of a record, keyed `(ecosystem, osv_id, modified, processor_version)` in a `ReplacingMergeTree`, with the full payload. Postgres and the compacted topic keep only the latest version, so this is the only history (Task 9a).
- ClickHouse's Kafka engine is the consumer, so no service of ours reads those topics. The sink's batch counters are in the log lines, and become Prometheus counters in Task 9.
- Every topic's value schema is registered in the Schema Registry by `ensure_topics`. Producers never register schemas.
- Built so far: ingest, processor, sink, schema validation, `osv.issues` and the ClickHouse tables (Tasks 1 to 4b). The read side, Celery, OPA and observability are planned.
- The Kafka exporter, Celery exporter and Django request metrics are left out of the diagram to keep it readable. Task 9 lists them.

| Unit | Holds | Rule |
|---|---|---|
| `schemas/` | `.avsc` per message type, one file per version (`raw_record/v1.avsc`, `processed_advisory/v1.avsc`, `dead_letter/v1.avsc`, `ingest_issue/v1.avsc`), and the vendored OSV JSON schemas | The contract. Every new field has a default |
| `src/osv_pipeline/` | Message models, OSV input models, schema validation, shared processing, `ecosystems/pypi.py` | Plain Python. No Django, no I/O |
| `src/advisories/` (Django app) | `Advisory`, `AdvisorySource`, admin, and the read side: identity, matching, selection, the lookup API | Pure functions for identity and matching. Views stay thin |
| `src/policies/` (Django app, Task 6) | `Policy`, its admin, the OPA client, the package check | Depends on `advisories` |
| `src/ingestion/` (Django app) | `IngestRun`, fetch sources, Kafka loops, Avro serialisation, sink, management commands, Celery tasks, admin | Depends on `advisories`, never the reverse |
| `docs/` | One page per component and concept, plus the ETL flow | Updated by each task |

Errors: specific exceptions with plain-literal messages (`RecordParseError`, `FeedDownloadError`, `RecordFetchError`, `NoBaselineError`, `OpaUnavailableError`, `InvalidVersionError`). The pure core raises them. Each stage turns a per-record failure into an issue and carries on. A failure of a whole run marks the run failed and leaves the cursor alone.

Kafka loops take their consumer and producer as parameters (Protocols), so tests can pass fakes. Tests against a real broker, registry, ClickHouse or OPA run only behind an `integration` pytest marker. Test fixtures are small hand-picked OSV JSON records stored next to the tests: the Django GHSA-2m34-jcjv-45xf, a versions-only MAL record, a multi-CVE GHSA, a withdrawn record, a GitHub Actions entry with no PURL, and a GRADLE record.

## Task breakdown

Every task ends with ruff, pyrefly and pytest passing, README, the task's `docs/` page and AGENTS.md updated, and a suggested commit message. Stop after each task for the user.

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
  - Write `ingest_issue/v1.avsc` (OSV ID, ecosystem, stage, reason as a string, detail, time, nullable run ID) and register it for `osv.issues`. Schema validation (below) is its only producer.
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
- **As built:** `ProcessorCodecs` gained `check_schema` and `write_issue`, and `BatchOutcome` gained `issues`. `ingestion/issues.py` mirrors `dlq.py`. The processor's `osv.processed` output didn't change, so no version bump. The demo record `DEMO-SCHEMA-1` also reached Postgres (removed by the later stack reset).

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

### Task 5: Lookup API (identity and matching at read time) (done)
- **Objective:** send a package coordinate and get its advisories. Send an ID and get the packages it affects. Authority decides which record is primary.
- **Guidance:**
  - Move the identity helpers into `advisories`: `source_prefix`, `priority_rank` (the table built inside the function, not a global) and `group_keys`. They were drafted in `osv_pipeline/identity.py` and are pure.
  - **ID to packages.** `GET /api/v1/lookup/advisories/<id>/` returns the group (every record with that ID as its own ID or alias), each with prefix, rank, `modified`, withdrawn state and its PyPI affected packages, read from `raw`. The primary record is the lowest rank, then the lowest ID. Add a GIN index on the aliases so the lookup isn't a scan, and check it with `EXPLAIN`.
  - **Package to advisories.** `GET /api/v1/lookup/packages/pypi/<name>/<version>/`. Normalise the name (PEP 503) and match PyPI `affected` entries. Match the version against `versions` (exact) and `ECOSYSTEM` and `SEMVER` ranges using `packaging` for PEP 440, handling `introduced`, `fixed`, `last_affected` and `limit`. Ignore `GIT` ranges and other ecosystems' entries. Drop withdrawn records. Group the matches and pick a primary per group. Return severity where the record has it (`database_specific.severity` for GHSA, CVSS vectors in `severity`), plus references. MAL has no severity, and the response says so.
  - Pure functions do the matching and selection. DRF views stay thin. The browsable API is the web page.
  - Start with jsonb queries over `raw`. Build `AffectedPackage` tables only if the `EXPLAIN` output or the matching code shows they're needed, and record why in the docs.
  - Errors: an unknown ID is 404, a package with no matches is 200 with an empty list, an unparseable version is 400 (`InvalidVersionError`).
- **Tests:**
  - Parametrised prefix and rank cases (GHSA, PYSEC, MAL, DEBIAN-CVE, DTLA, DTSA, GRADLE, garbage). Ties go to the lowest ID.
  - Group keys for single-CVE, seven-CVE, GHSA-only and upstream-only records.
  - Matching: the Django ranges in order, a versions-only MAL entry, `last_affected`, `limit`, `GIT` ranges ignored, a multi-ecosystem record, a withdrawn record, and PEP 440 oddities (`1.0.post1`, `1!2.0`, a pre-release, an invalid string).
  - DRF test client: both endpoints, the 404 and 400 cases, and a flat query count.
- **Demo:**
  - `CVE-2020-13596` returns GHSA-2m34-jcjv-45xf and PYSEC-2020-32 with their ranks, and GHSA as primary.
  - `django` at `3.0.6` is affected and `3.0.7` isn't.
  - A known malicious package shows MAL as primary with no severity.
  - `EXPLAIN` shows the alias lookup using the index.

### Task 6: Policies in Rego, managed in the admin
- **Objective:** define Rego policies in the admin, and see their effect on a package and on an advisory.
- **Status:** design agreed. 6a done. Build order is 6a, 6b, 6c, 6d, 6e, stopping after each for the user.

#### Routes
`lookup/` returns facts and `policy/` returns verdicts about them. A lookup response never contains a policy section, and policy input is built from the same domain objects the lookup uses (`VulnerabilityGroup`, `IdLookup`), never from a serialised response. That keeps the data flow a straight line: lookup, input builder, OPA, verdicts.

| Route | Meaning | Status |
|---|---|---|
| `GET /api/v1/lookup/advisories/<id>/` | Records for an ID and the packages they affect | Built (Task 5, renamed) |
| `GET /api/v1/lookup/packages/pypi/<name>/<version>/` | Vulnerabilities affecting a package version | Built (Task 5, renamed) |
| `GET /api/v1/policy/packages/pypi/<name>/<version>/` | Would this package be blocked, and by which policy. A dry run, always 200 | 6c |
| `POST /api/v1/policy/packages/` | The same for a list (capped near 100), with a summary | 6c |
| `GET /api/v1/policy/advisories/<id>/` | Which policies fire on this vulnerability, with reasons | 6c |

URL names: `lookup-advisory`, `lookup-package`, then `policy-package`, `policy-packages`, `policy-advisory`.

Optional, only if time allows, in this order:
1. `?policy=<name>` on both GET routes, to try a disabled or draft policy under a scratch package before enabling it.
2. A `policy_impact <name>` command that evaluates a policy over every advisory and prints counts by outcome, source and severity (about a minute, so a command and not an endpoint).

#### Decisions (agreed)
1. **Input schema.** The Rego input has the same schema as the package lookup (`package`, then `vulnerabilities[*]` with `primary` source, rank, severity and references, plus `records`). `matched` is trimmed to the ranges that hit, plus a listed version only when it was the hit. That also shrinks the lookup response (about 211 KB for django 3.0.6, mostly `versions` lists).
2. **The admin stores only the rule body.** The system prepends `package policies.<name>`, so two policies can't merge or hijack a package path. A body with its own `package` line is rejected. Compile errors have their line numbers adjusted for the added header. The name is a slug (`^[a-z][a-z0-9_]*$`), because it becomes part of a Rego package path.
3. **Reconcile before every check, so it fails closed.** OPA forgets everything on restart, and a missed push would otherwise read as "no denials". Each check lists OPA's policies and compares their text with what Postgres would generate for every enabled policy. It pushes any that differ or are missing, and deletes extras under `policies/`. OPA unreachable is a 503, never an allow.
4. **OPA is network-isolated, because capabilities don't work on the server.** The plan was a capabilities file removing `http.send`, `opa.runtime` and `net.lookup_ip_addr`. In 6a that turned out to be unavailable: `opa run --server` has no `--capabilities` flag (only `build`, `check` and `eval` do), and an unrestricted server ran `http.send` against the `web` container. Instead OPA sits alone on an `internal: true` compose network that only `web` joins. It has no route to the internet, Postgres, Kafka or the registry, and it publishes no host port. What remains: a policy can still call `web`, and `opa.runtime()` works, but OPA's environment holds nothing secret. Documented as a gap. A capabilities file was generated and then deleted, because nothing could load it and it read as if OPA did. `opa check --capabilities` would enforce one if we ever bake the binary into the image. Rego v1 syntax is the default in OPA 1.x. Pinned image `openpolicyagent/opa:1.23.2`.
5. **Two seeded policies, enabled by default:** `block_malware` (a primary record from MAL) and `block_severe` (GHSA label HIGH or CRITICAL). GHSA labels are LOW, MODERATE, HIGH and CRITICAL, so there is no MEDIUM. MAL records have no severity at all, which is why malware is its own policy.
6. **No authentication.** Out of scope for the whole project. OPA is reachable only on the compose network plus localhost.
7. **httpx moves up from Task 7 to 6a.** Task 7 reuses it.

#### Rego conventions
A policy body defines a `deny` set. Each member is a reason, free-form JSON, and the API returns it as given. The recommended keys are `vulnerability` (the display ID), `record` (the primary record ID) and `message`.

```rego
deny contains reason if {
    some v in input.vulnerabilities
    v.primary.source == "MAL"
    reason := {"vulnerability": v.id, "record": v.primary.id, "message": "malicious package"}
}
```

Evaluation is `POST /v1/data/policies/<name>/deny` with `{"input": …}`. An empty set, or an undefined result, means no denials. Rego can reference another policy's `deny`, and OPA rejects recursive references at compile time, which surfaces as a validation error on save.

#### Shapes
- **Input (package check):** `{"package": {"ecosystem": "PyPI", "name": "django", "version": "3.0.6"}, "vulnerabilities": [{"id": "CVE-2020-13596", "group": "CVE-2020-13596", "primary": {"id", "source", "rank", "modified", "summary", "severity": {"label", "vectors": [{"type", "score"}]}, "references": [{"type", "url"}], "matched": […trimmed…]}, "records": […]}]}`.
- **Input (advisory check):** the same, with `"package": null`. There is no version to filter by, so each group's primary is chosen among all live records in the group and `matched` is empty. Policies that read `input.package` must handle `null`.
- **Package verdict:** `{"package": {…}, "blocked": true, "policies": [{"name": "block_malware", "blocked": true, "reasons": […]}, {"name": "block_severe", "blocked": false, "reasons": []}]}`.
- **Batch:** `{"results": [<package verdict> or {"package": {…}, "error": "…"}], "summary": {"total": 20, "blocked": 3, "errors": 1, "by_policy": {"block_malware": 2, "block_severe": 1}}}`. One bad item (an invalid version) is an `error` entry, not a 400 for the whole request.
- **Advisory verdict:** `{"id": "CVE-2020-13596", "blocked": true, "policies": […same shape…], "vulnerabilities": ["CVE-2020-13596"]}`.
- **Statuses:** 200 verdict, 400 invalid version or malformed body or a batch over the cap, 404 unknown advisory ID, 503 OPA unavailable, 500 a stored record we can't read (as in Task 5).

#### Failure modes
- **Save in the admin.** Validation compiles the body under a scratch package (`scratch.<name>`, installed as `scratch/<name>` and then deleted), because OPA has no dry run. OPA unreachable at save time is a validation error ("can't validate"), so nothing unvalidated is stored. The real install runs on commit. If that push fails, the admin shows a warning and the next check reconciles it.
- **OPA restarts.** It's empty until the next check reconciles it. `sync_policies` does the same by hand.
- **Policy that errors at evaluation.** Tested in 6a. By default OPA turns a runtime error inside a rule (such as dividing by zero) into *undefined*, which reads as "no denials", so a broken policy would allow everything. `OpaClient.deny` always sends `strict-builtin-errors=true`, which makes OPA return a 500 (`eval_builtin_error`). That 500, and a `eval_conflict_error` 500, become `OpaEvaluationError` and fail the whole check. A missing policy is also an empty `{}`, which is why reconcile runs first.
- **Disabled or deleted policy.** Removed from OPA by the next reconcile.

#### Build order
- **6a (done).** Pinned `opa` compose service on an internal network, `httpx` pinned, and `policies/opa.py`: an injected-client `OpaClient` with put, delete, list and `deny`. Errors: `OpaUnavailableError`, `OpaEvaluationError`, `RegoCompileError` (carries `RegoError(message, row)`). No healthcheck: the plain image is distroless, and the `-debug` image's busybox has no `wget` or `nc`. The `policies` app exists (no models yet) and isn't in `INSTALLED_APPS` until 6b. Settings (`OPA_URL`, timeout) arrive with the wiring in 6b/6c.
- **6b (done).** New `policies` app. `Policy` has a unique slug name, a description, the Rego body, an enabled flag and `updated_at`. Its admin is the one editable admin. Validation on save, install on commit, the `sync_policies` command, and a data migration for the two seeds. Built as admin hooks (`save_model`, `delete_model`, `delete_queryset`) that reconcile once on commit, not as model signals: the warning message needs the request, and reconcile (6c) heals writes made any other way.
- **6c (done).** The input builder (pure), reconcile-then-evaluate, the three policy routes, trimming `matched`, and the 503 mapping.
- **6d (folded in).** Docs and the demo are in the README. The optional `policy_impact` command became the admin's impact preview (see 6e); `?policy=<name>` is dropped.
- **6e (done, changed shape).** Started as a browser Wasm "Try it" panel (compile a draft with `opa build -t wasm`, run it in the browser with `@open-policy-agent/opa-wasm`, compare with the server). It was built and verified in headless Chrome, then removed at the user's request, and the page now has only the impact preview. What stayed: `POST` admin endpoint `preview/impact/` runs the draft over every live advisory group (`advisories/catalog.py`, `policies/impact.py`) on the server with strict errors, and returns up to 100 blocked rows with a count of how far the scan got (20 s limit, then a partial table). Measured on 19,466 groups: catalog 3.5 s, 0.8 ms per evaluation, full scan with no matches 18.5 s.
  - Spike finding worth keeping (opa-wasm 1.10.0, OPA 1.23.2): a runtime error such as `1 / count(input.vulnerabilities)` over an empty list returns `[{"result": []}]` in Wasm ("no denials"), where the server's `strict-builtin-errors=true` returns a 500. The Wasm ABI and the JS SDK have no strict mode. Wasm also rounds division to 18 significant digits, where the server uses floating point. `opa build` prints its errors on stdout.

#### Tests
- The input builder is pure and tested on its own, including the null package.
- The OPA client with `httpx.MockTransport`: success, a compile error, a 5xx, a timeout.
- Save of invalid Rego is rejected, and so is a body containing a `package` line. Disabling removes the policy. `sync_policies` and reconcile are idempotent, and a policy missing from OPA is pushed before the check.
- Policy endpoints with a fake OPA: blocked, allowed, two policies disagreeing, OPA down (503), a batch with a summary and one bad item, an advisory with a null package.
- Integration against the real OPA: the seeded policies block a MAL package and allow a clean one. A throwaway container of the pinned image (random localhost port) tests the client in 6a. Network isolation is a compose property and is checked by hand, not in tests.

#### Demo
Edit a policy in the admin, break it and read the compile error, fix it. Check a MAL package: blocked by `block_malware`. Check `django` 3.0.6: blocked by `block_severe`, with the CVE and record in the reasons. Post a small requirements list and read the summary. Disable a policy and the same check is allowed. Stop OPA and get a 503. Show `http.send` to `postgres` failing from inside OPA.

### Task 7: Download and sync (done)
- **Objective:** no local files needed, and later runs fetch only what changed.
- **Guidance:**
  - `httpx` is already a dependency (added in Task 6a for the OPA client). Use explicit timeouts and an injected client here too.
  - `pypi_ingest` with no `--zip` downloads `PyPI/all.zip` to a temp file. That's a rebuild.
  - `pypi_ingest --sync` reads `PyPI/modified_id.csv` with a pure `changed_since()` that stops on lines strictly older than the last successful run's `cursor_after`. It fetches each changed `<id>.json` and publishes it.
  - With no baseline it raises `NoBaselineError`. A failed single record becomes `fetch_error`, and a malformed line `feed_line_malformed`. A failed change-feed fetch fails the run.
- **Tests** (`httpx.MockTransport`): a successful download; HTTP 500, timeout and a truncated zip each give a failed run with no cursor; the stop rule; ties at the cursor; an empty feed; a malformed line; no baseline; one record 404s while the rest succeed.
- **Demo:** after the bulk load, a sync publishes only the records changed since the export, each traceable from run to advisory in the admin.

### Task 8: Celery schedule, and a record changing under us (done, smaller than planned)
- **Objective:** the PyPI sync runs itself every 5 minutes, safely, and a change upstream shows up in the lookup API.
- **Guidance:**
  - Add Redis, a Celery worker and beat to compose, plus `config/celery.py`. Broker and backend URLs come from env, with the JSON serialiser only.
  - The `sync_ecosystem(ecosystem)` shared task calls the same sync function, with the schedule in settings.
  - A Postgres advisory lock (`pg_try_advisory_lock`) per ecosystem is shared with the bulk command. A sync that finds it held logs a skip and exits.
  - Transient `httpx` errors retry automatically with backoff and jitter.
  - Remove the unused `django-celery-beat` unless the user wants schedules editable in the admin. Ask.
  - Make updates visible: check that the admin shows when an advisory was last written. If it doesn't, add the timestamp.
- **Tests** (eager mode): the task calls the sync; a held lock means a skip with no run row; a transient error retries; a permanent error fails without retrying.
- **Demo:**
  - New `IngestRun` rows appear every 5 minutes with no manual action.
  - The adding-a-CVE case: look up `GHSA-2m34-jcjv-45xf` and see its group. Publish a copy to `osv.raw.pypi` with a later `modified` and an extra alias (`CVE-9999-0001`). The sink reports one `updated`, and looking up `CVE-9999-0001` now returns the GHSA record. The group grew with no step of ours recomputing it.
  - A real change: wait for the schedule to pick up a record that changed upstream, and follow it from run to advisory.

### Task 9: Metrics and dashboards
- **Objective:** see ingestion failures, consumer lag, freshness and endpoint latency on a dashboard.
- **Guidance:**
  - Add pinned `prometheus` and `grafana` compose services. Datasources (Prometheus and the ClickHouse plugin) and dashboards are provisioned from files in the repo, so the stack comes up with them.
  - **Endpoints.** `django-prometheus` gives request counts, errors and latency histograms per view. Add a histogram around the OPA call.
  - **Pipeline.** The processor and sink expose `/metrics` through `prometheus_client`: batches, messages consumed and produced, dead letters, issues, and batch duration, each labelled by stage. Labels never carry OSV IDs.
  - **Lag.** A pinned Kafka exporter reports consumer group lag for the processor, the sink and the two ClickHouse groups.
  - **Freshness and failures.** `osv_ingest_last_success_timestamp_seconds` per ecosystem (a timestamp, so a rule computes the age with `time()`), and `osv_ingest_runs_total{ecosystem,status}`, both read from `IngestRun` when Prometheus scrapes. Celery task metrics through a pinned Celery exporter (worker events switched on; the exporter also reports the Redis queue length).
  - **Postgres.** A pinned `postgres-exporter` with its own `pg_monitor` role: connections, transactions, locks, database size, cache hit ratio and per-table stats for `advisories_advisory` (live and dead tuples, sequential versus index scans), plus one custom query counting held advisory locks (our sync lock).
  - **Issues.** Grafana queries `ingest_issues` in ClickHouse for counts by reason and outcome.
  - Dashboards: pipeline health (lag, throughput, dead letters, issues, freshness) and API (rate, errors, p50/p95/p99 per endpoint, OPA latency).
  - Two or three Prometheus rules (lag growing for 5 minutes, no successful sync for 15, a 5xx ratio). They show in the Prometheus UI. There's no Alertmanager.
- **Steps.** 9a ClickHouse advisory history, 9b web metrics, 9c processor and sink metrics, 9d Prometheus, the Kafka, Postgres and Celery exporters and the rules, 9e Grafana (all done). A third dashboard, infrastructure, holds the Postgres and Celery panels. The lag rule is `ConsumerLagHigh` (above 1,000 for 5 minutes), not "growing": a stopped consumer on a quiet topic has flat lag.
- **Tests:** metric names and labels checked against the registry; a counter moves when a fake batch has a dead letter; an integration check that Prometheus reports every target up.
- **Demo:** stop the sink and watch its lag climb and the rule fire. Plant a bad record and watch the dead-letter and issue panels. Loop requests at the API and watch latency.

### Task 10: Docs
- **Objective:** the README and `docs/` explain the system well enough that someone could build it from them.
- **Guidance:**
  - README: what the system is, the end goal, one diagram, how to run it, and an index of the pages below.
  - `docs/`: architecture (components and how they depend on each other), the ETL flow with sequence diagrams (bulk load, sync, a failed record, an update reaching the lookup API, a policy check), and a page per concept: Kafka and KRaft, Avro and the registry, DLQ and issues, the upsert rule and idempotency, identity and authority, policies and OPA, metrics, ClickHouse for issues. A running-it page holds every command. A gaps page holds the known gaps.
  - Earlier tasks update their pages as they land. This task checks that the pages agree with each other and with the code: every command runs, every diagram matches the services, and no page contradicts another. The diagrams drifted from the code once already.
  - Write in the project voice (the `sound-like-me` skill) and run the AI-ism scrub.
  - A pytest fails on a broken relative link inside the docs.
- **Tests:** the link check, plus a read-through of each sequence diagram against the code it describes.
- **Demo:** follow the README from a clean checkout to a blocked package, with nothing but the docs.

## Documented gaps (README and docs)
- No per-record history, so we can't yet reproduce past decisions. The lookup shows only the latest version of each record.
- No authentication on the API. A real deployment would put auth in front of this.
- Rego is code written by an admin. OPA's sandbox and the disabled `http.send` limit the damage, and the docs say so.
- Ranks are one global table. Per-ecosystem ranking may be needed once more than PyPI exists.
- GRADLE and DTSA have no rank in the given table and rank as unknown. The table lists `DTLA`, which may be a typo for DTSA. These are questions for the team that owns the table.
- Only PyPI is ingested. Maven and Debian are deferred. Debian's `upstream` grouping and distro qualifiers are untested here.
- A new OSV schema release needs a new vendored directory by hand. Until then, records declaring it get an `unknown_schema_version` issue and are checked against the newest schema we hold.
- Data-quality findings from a measurement pass over the PyPI feed:
  - MAL records carry no severity (12,156 of 12,182), so a blocked pull's severity must come from policy.
  - 157 records have `affected` entries for other ecosystems alongside PyPI ones. Matching filters on `package.ecosystem`.
  - Range shapes vary: `fixed`, `last_affected` only (1,490), no end at all (6,595, mostly MAL), `versions` list with no ranges (5,857), and `GIT` ranges (1,545) that can't match a PyPI version.
  - 11 PYSEC records have neither ranges nor versions, and `PYSEC-2024-258` has `introduced == fixed`.
- Version matching skips what it can't evaluate. 53 of 53,954 PyPI range events (0.1%) and 2,870 of 1.48 million listed versions (0.2%) aren't PEP 440. A range with an unreadable event never matches, which fails open for those ranges.
- The candidate query assumes stored package names are PEP 503 normalised (0 of 32,478 PyPI entries aren't). A non-normalised stored name would be missed, which fails open. The PyPI processor now raises a `non_normalised_package_name` issue for any such record, so it shows up in ClickHouse. It checks records as they pass through, so existing records are only checked when the raw topic is replayed (a direct scan found 0 of 27,280).
- The API has no authentication, no pagination and no throttling. The package endpoint returns every vulnerability at once (96 groups for django 4.2.0, about 200 KB for django 3.0.6, mostly `versions` lists).
- The ID lookup lists only PyPI packages. Entries for other ecosystems inside a record are dropped.
- `IngestionIssue`'s primary key is a lie: `kafka_offset` isn't unique across partitions and topics. Nothing may look a row up by pk, and the admin has no detail pages.
- Dead letters aren't re-driven: they're data-quality failures, not retries. Their original bytes live only in Kafka for 30 days.
- A process killed mid-run leaves its `IngestRun` marked `running`.

## Later (not this plan)
Maven, then Debian, with the Log4Shell cross-ecosystem group as the demo. A pull endpoint that returns a 403 from the check verdict. Authentication. Per-ecosystem ranks. A ClickHouse history sink on `osv.processed`. The `AffectedPackage` tables, if Task 5 shows they're needed. A schema v2 for `processed_advisory` the first time a change needs a new field.

- Evaluate compiled Rego (Wasm) instead of running an OPA server, or in the browser. Spiked in 6e and dropped: it needs `opa build -t wasm` on save and it hides runtime errors (see 6e).

## Boy Scout suggestions
- Bound the existing lower-only pins in `pyproject.toml` in Task 1 (agreed as part of Task 1).
- The user could add the GRADLE and DTSA questions to their work notes. Suggest it; don't edit their notes.
- `settings.AVRO_SCHEMAS_DIR` also locates `schemas/osv/`, so the name is misleading.

# Agent Notes - OSV Ingestion Project

Pair-programming learning project. The user is new to security, Django, Avro and modern Kafka (has 5-year-old Kafka knowledge). Discuss, then build in small chunks, and explain the why. Stop after each task: demo, concepts, suggested commit message (`<message>`, imperative, no issue IDs). Never commit for the user. Keep README.md (for the user) and this file current after every task. The plan is `plan.md`; follow it task by task.

## Goal

Ingest OSV feeds through Kafka. By the end of the week: hit an endpoint and have a pull blocked by a CVE or MAL record, with an explanation (record, source, severity). Priorities: ingestion, policy management, observability. The user starts a Senior SE role on a Django stack.

## Stack

- Django + DRF, Postgres, Kafka (KRaft, single node), Confluent Schema Registry, Avro via `confluent-kafka` + `fastavro`
- Later: Celery + Redis (Task 8), OPA/Rego, ClickHouse
- No ECS. Everything runs through docker compose.

## Layout

```
src/config/           # Django project; settings read env, fail loudly; admin_mixins (ReadOnlyAdminMixin),
                      #   routers (ClickHouseRouter: ClickhouseModel -> the "clickhouse" database)
src/advisories/       # Django app: Advisory, AdvisorySource, admin; services.store_advisory (upsert rule)
src/ingestion/        # Django app: IngestRun, sources, publish, runs, provisioning, avro, kafka,
                      #   loop (consume-until-stopped), processor, sink, dlq (dead_letter, to_dlq),
                      #   issues (new_issue, to_issues_topic), osv_schemas (load_validators), admin,
                      #   shutdown (stop_on_signals), jobs (real wiring), commands
src/osv_pipeline/     # pure Python, no Django/I/O: messages (RawRecord, ProcessedAdvisory, IngestIssue,
                      #   DeadLetter), schema (OsvRecord), schema_validation (validate_schema),
                      #   process(), ecosystems/<eco>.py (ProcessorSpec + version)
schemas/<type>/vN.avsc  # Avro contract; copied to /app/schemas; settings.AVRO_SCHEMAS_DIR
schemas/osv/<version>/schema.json  # all 25 released OSV JSON Schemas, 1.0.0 to 1.9.3; never edited
clickhouse/init.sql   # ClickHouse DDL (Kafka engine + views + ingest_issues); create-if-missing only
tests/                # mirrors src/; tests/ is a package (pythonpath ".") so helpers import
tests/ingestion/codecs.py # real-Avro dead-letter codec + osv_fixture(); shared by stage tests
tests/ingestion/fakes.py  # FakeProducer, FakeConsumer (serves from committed offsets, so
                          #   passing .committed to a new one simulates a restart); import explicitly
tests/integration/    # @integration marker, deselected by default; needs compose stack
```

## Conventions in force

- Config only via env vars. Host values in `.env`; compose overrides them for containers (`postgres:5432`, `kafka:9092`, `http://schema-registry:8081`).
- loguru, type hints, single-line why-docstrings, functions ~10 lines, C901 ≤ 10.
- **Exceptions carry their message in `__init__`** (ruff TRY003 proper); raise sites are `raise XError() from exc`. For Django's `CommandError`, pass `str(exc)`.
- Kafka collaborators are injected as Protocols (`ProducerLike`, `ConsumerLike`) so tests use fakes. Real wiring lives only in `ingestion/jobs.py`.
- Stages: consume batch → route each message to an `Outbound` (output topic or `osv.dlq`) → `send_and_flush` once → bare `consumer.commit(asynchronous=False)` only if complete. We decide *when* to commit; librdkafka's stored offsets (`enable.auto.offset.store`, set explicitly) decide *which*. Don't compute offsets by hand unless processing stops being one synchronous batch at a time. Per-record failures are dead-lettered; infrastructure failures raise and the service restarts (`restart: unless-stopped`).
- Schema findings are issues, never rejections. `validate_schema` (pure) returns `SchemaFinding`s, one `schema_invalid` per record plus `unknown_schema_version` when the declared version isn't vendored. The processor emits them to `osv.issues` beside the processed advisory. Only what the processor can't read (bad JSON, bad `modified`, id/key mismatch) is dead-lettered.
- The processor has three outputs (`osv.processed`, `osv.issues`, `osv.dlq`) in one `send_and_flush`, then the commit. `route` returns a tuple of `Outbound`. An issue that can't be encoded dead-letters the whole record.
- Admin classes for pipeline-owned data use `ReadOnlyAdminMixin` first in the bases.
- Bump a processor's `version` in `osv_pipeline/ecosystems/<eco>.py` whenever its output changes.
- No positional tuples as records: use frozen Pydantic models (`MessagePosition`, `DeliveryTracker`, test `Produced`, test `PartitionRef`). Frozen models are hashable, so they can key dicts. Tuples only for homogeneous immutable sequences (`tuple[TopicSpec, ...]`). Non-Pydantic field types need `arbitrary_types_allowed`.
- Producers never register schemas (`auto.register.schemas: False`); `ensure_topics` registers and sets `BACKWARD_TRANSITIVE`. New schema versions: add a new `vN.avsc`, keep old ones, every new field has a default, strings not enums.
- Per-file ruff ignores: `settings.py` E501, `manage.py` TRY003, `**/models.py` RUF012 (Django Meta lists).
- Bounded pins: next minor for Django-family and 0.x, next major otherwise.
- Migrations: `docker compose run --rm web python manage.py migrate`, never at container start.

## Decisions (Task 1)

- Raw envelope keys by zip filename stem (verified == `id` for all 27,280 PyPI entries), so unparseable payloads still flow. `modified` is best-effort and nullable; judging records is the processor's job.
- Added `ingest_run_id` (nullable, default null) to the raw envelope beyond the plan, so Task 4 issues can point back to the publishing run.
- `IngestRun` has `source` and `error` fields; baseline = a succeeded run with a non-null `cursor_after`.
- Max record sizes: PyPI 76 KB, Maven 49 KB, Debian 68 KB. Kafka's 1 MB default is fine.
- `confluent-kafka` 2.16.2 has cp314 manylinux wheels, so no C build.
- Images: `apache/kafka:4.3.2`, `confluentinc/cp-schema-registry:8.3.3`.

## Gotchas

- Postgres is on host port 5432. An unrelated Postgres once held that port and Django silently connected to it (password auth failed). If 5432 is taken again, compose fails to bind: check `ss -ltnp '( sport = :5432 )'` before pointing `.env` elsewhere.
- Don't pipe commands whose exit code matters into `grep`/`tail`: the pipe hides it (bit us with `startapp` and `pypi_ingest`).
- `cp-schema-registry` has no curl/wget. Its healthcheck uses bash `/dev/tcp`.
- `kafka-avro-console-consumer` logs to stdout; filter for the message line. Use `--formatter-property`, since `--property` is deprecated.
- Schema IDs are global and never reused; integration tests consume IDs under throwaway subjects.
- `startapp` must run from `src/` with no pre-existing directory, because an empty `src/ingestion` counts as a namespace package and conflicts.

## Decisions (Task 2)

- DLQ added at the user's request: one `osv.dlq` (30 days, delete policy) with a `stage` field; error details in the Avro value (`dead_letter/v1`), original key/value as Avro `bytes`. Kept separate from `osv.issues`, which is for caveats on records that went through. `parse_error`/`deserialisation_error` issue reasons are gone; those are dead letters.
- Processed v1 carries `payload` (the original JSON) beyond the plan's field list, because the sink only reads `osv.processed`.
- `send_and_flush(Outbound...)` added beside Task 1's `publish_records`, which is unchanged (see Boy Scout).
- `make_producer(client_id)` now takes a client id.
- Processor: group `osv-processor-pypi`, `enable.auto.commit=False`, `auto.offset.reset=earliest`, batches of 500, poll timeout 1 s.

## Gotchas (Task 2)

- Avro body errors come from fastavro unwrapped (`EOFError`, `ValueError`); only framing errors are confluent `SerializationError`. `avro.py` wraps both into our own exceptions.
- `kafka-consumer-groups --reset-offsets` refuses while the group has active members: stop the service first.
- JSON can't carry a dead letter's non-UTF-8 bytes; tests encode dead letters with fastavro and the real `.avsc`.
- confluent `Message(...)` is constructible, so fakes return real `Message` objects.

## Decisions (Task 3)

- `advisories` app owns the data; `ingestion` depends on it, never the reverse. The upsert rule is a plain Django service (`advisories/services.py`), not in the sink.
- Shared advisory fields are overwritten when the ecosystem's slice is created/updated **and** incoming `modified` ≥ advisory's (≥ so processor-version bumps apply). Text columns store "" for absent, not NULL. `raw` is jsonb (parsed payload).
- Batch = one `atomic()`; each `store_advisory` is `@transaction.atomic` (a savepoint). `DataError`/`IntegrityError` dead-letter the message; other DB errors crash the stage.
- Order: DB commit → flush dead letters → Kafka commit.
- Sink group `osv-postgres-sink`, stage `postgres-sink`. Throughput about 550 msg/s, one row at a time.
- Left for Task 9: redundant FK index on `advisorysource.advisory_id`.

## Gotchas (Task 3)

- Don't call `close_old_connections()` inside code that tests run: within pytest-django's transaction it closes the test connection. It lives in `jobs._with_fresh_connection`.
- pyrefly has no Django plugin: declare FK `<name>_id: int` annotations on models where code reads them.
- Real-COMMIT behaviour needs `@pytest.mark.django_db(transaction=True)`; the default wraps each test in a transaction, so inner `atomic()` blocks are savepoints.
- `osv.processed` holds about 9,104 duplicate messages from a partition-2 replay until compaction runs; the sink treats them as `unchanged`.

## Decisions (Task 4)

- Dead letters are data-quality failures nobody re-drives, so there is no `DeadLetter` table, no `dlq-sink` and no re-drive. Issues and dead letters go to ClickHouse (Task 4b) as one `ingest_issues` table (`outcome` accepted/rejected). Two Kafka topics stay, because the payloads differ (dead letters carry original bytes). `IngestRun` stays in Postgres: it is state, and holds the cursor.
- Measured before building: all 27,280 PyPI records are schema-valid under their declared version. Other findings (MAL has no severity, 157 records carry other ecosystems, four range shapes, 11 PYSEC with nothing to match) are in `plan.md` gaps, for Task 6 and matching.
- Ecosystem checks: `ProcessorSpec.checks` (tuple of `Callable[[str], tuple[SchemaFinding, ...]]`), run after the schema check, same issue path. PyPI's `non_normalised_names` (in `ecosystems/pypi.py`) raises `non_normalised_package_name`. Issues don't change `osv.processed`, so no `processor_version` bump (the earlier note that one was needed was wrong). Rebuild `pypi-processor` for it to run live.
- One `schema_invalid` issue per record (first error path and message, "(and N more)", capped at 300 chars). Version choice: declared, else closest older, else oldest; absent means 1.0.0 (OSV spec); garbage means newest.
- Issue key is the OSV ID. `ingest_issue/v1` is registered on `osv.issues-value` by `ensure_topics` (schema id 3 on a fresh stack). `ProcessorCodecs` fields are `check_schema` and `write_issue`. No processor version bump, because `osv.processed` output didn't change.
- Admin is read-only (`config/admin_mixins.py`): advisories rebuild from Kafka, and runs carry the cursor. whitenoise 6.12 with default (non-manifest) storage; `collectstatic` runs in the Dockerfile with dummy env on that one `RUN`.
- `jsonschema` 4.26 runs at about 1,700 records/s, so a full PyPI replay takes about 16 s of validation on top of the processor's 5.
- `settings.AVRO_SCHEMAS_DIR` now also locates `schemas/osv/`. The name is a small lie (Boy Scout candidate).

## Decisions (Task 4b)

- ClickHouse reads Kafka itself (Kafka engine, `AvroConfluent`, registry URL), so no Python consumer and nothing in Django touches ClickHouse. Verified with a spike before building. Image `clickhouse/clickhouse-server:26.11.20.21`, user and password from `.env` (`CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, required by compose), HTTP on 8123.
- No `sink_batches` table: DLQ metrics are `count()` over `rejected` rows, and batch counters stay in the logs. Dropped on purpose, so don't re-add it without a reason.
- Plain `MergeTree`, duplicates allowed. Each row keeps the Kafka topic, partition and offset it was read from. `count()` is issues, `uniq(osv_id)` is records.
- `kafka_handle_error_mode = 'stream'`: undecodable messages become `kafka_errors` rows (position, error, raw bytes) and the consumer carries on.
- Dead-letter original bytes are not stored. Text columns use `''` for unknown, absent numbers are `Nullable`.
- Consumer groups `osv-clickhouse-issues` and `osv-clickhouse-dlq`. `init.sql` runs once on an empty data volume and never alters. Change a table by hand.
- Admin over ClickHouse: `django-clickhouse-backend` 2.0 (pulls `clickhouse-driver` 0.2.11), second database `clickhouse` on the native port (env `CLICKHOUSE_HOST`, `CLICKHOUSE_NATIVE_PORT`, default 9000, published by compose). `IngestionIssue` in `ingestion/models.py` (admin label "Ingestion issues"; not the Kafka message `IngestIssue`) is unmanaged over `ingest_issues`. Django's admin rejects `CompositePrimaryKey`, so `kafka_offset` is the declared pk (not unique) and `list_display_links = None`. Read-only through `ReadOnlyAdminMixin`.
- The live test (`tests/integration/test_clickhouse.py`) runs the real `init.sql` in a throwaway database on throwaway topics, by substituting topic and group names. It asserts no `'osv.` string survives, so it can never read the real topics.

## Gotchas (Task 4b)

- The Kafka engine flushes about every 7 seconds, so tests poll for rows instead of sleeping once.
- Drop the throwaway database with `SYNC` so its consumers stop before the topics are deleted.
- ClickHouse's HTTP interface takes one statement per request, so the test splits `init.sql` on `;` after stripping `--` comment lines. Don't put a `;` inside a comment or string in that file.
- The Dockerfile's `collectstatic` dummy env must include every required setting. Adding `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` to settings broke the build until they were added there. A failed `compose up --build` leaves the old container running, so check the build output, not just the later commands.
- Pytest-django makes `test_osv` on the real ClickHouse only for tests that ask for it (`django_db(databases=["default", "clickhouse"])`), so those are integration tests and the unit suite doesn't need ClickHouse.
- A model with a fake primary key (`kafka_offset`) must never be fetched by pk.
- `docker compose up` refuses to start without `CLICKHOUSE_PASSWORD`. An older `.env` needs the three `CLICKHOUSE_*` lines from `.env.example`.

## Gotchas (Task 4)

- zsh ties the variable `path` to `PATH`. A `for path in ...` loop wipes the command search path (`command not found: curl`). Use another name.
- A Pydantic field named `validate` shadows the deprecated `BaseModel.validate`. pyrefly catches it. Use `check_schema`.
- jsonschema reports all unexpected properties as one `additionalProperties` error. Count errors, not properties, in tests.
- The OSV schema's `id` pattern allows known prefixes only, so `DEMO-*` IDs get a second error.
- A non-editable field (`auto_now`) in an admin inline's `fields` must also be in `readonly_fields`, or the form build fails.
- whitenoise warns when `STATIC_ROOT` doesn't exist. On the host nobody runs `collectstatic`, so pytest filters that warning.
- Running `ruff format` rewraps lines, so a scripted string edit written against the old text can stop matching. Re-read the file first.

## Status

Done: Tasks 1-4b. 27,280 advisories in Postgres (stack reset and reloaded from `/tmp/pypi_all.zip`, no demo plants), rebuildable by truncating and rewinding `osv-postgres-sink`. 389 unit tests green. `ingest_issues` is empty (the real feed raises no issues).

Plan rewritten (see `plan.md`): Task 5 lookup API, 6 policies (OPA, Rego in the admin), 7 download and sync, 8 Celery plus the "CVE added later" demo, 9 metrics (Prometheus, Grafana), 10 docs. Identity and authority are read-side, computed at query time from `Advisory.raw`, not in the processor, so there is no processed schema v2 and no `unknown_prefix` issue. Ranks use the table we were given as written: 1-based (MAL=1), lowest wins, DTLA not DTSA, unknown=9, one global table, ties go to the lowest ID within an ecosystem. Grouping is key-set, one level deep. Debian and Maven deferred, no auth, no ADRs (the project is a how-to). Docs are updated per task in `docs/`.

Task 5a done (uncommitted): `advisories/identity.py` (rank table, `source_prefix`, `group_keys`), `advisories/lookup.py` (`records_with_key`), GIN indexes on `raw->'aliases'` and `raw->'upstream'` (migration 0002, applied locally along with ingestion 0002), `django.contrib.postgres` in `INSTALLED_APPS`, a system-checks test. Task 5b done (uncommitted): `advisories/affected.py` (`affected_packages(raw, ecosystem)`, frozen `AffectedPackage`/`AffectedRange`/`RangeEvent`, `normalise_name`), `advisories/exceptions.py` (`MalformedAffectedError`), `packaging>=26.3,<27` added. Task 5c done (uncommitted): `advisories/matching.py` (`parse_version`, `package_affected`, `matching_entries`, frozen `ParsedEvent`), `InvalidVersionError`. A range with an unreadable event never matches (fails open, 53 events); GIT ranges never match; events are sorted by version with introduced first at ties. Task 5d done (uncommitted): `group_keys` is now the given rule (CVEs, else GHSAs, else own ID), `advisories/selection.py` (`Finding`, `VulnerabilityGroup`, `group_findings`: primary = lowest rank then lowest ID, display ID = the CVE if the group is one), `advisories/packages.py` (`pypi_candidates`, `pypi_vulnerabilities(name, version)`), GIN `jsonb_path_ops` index on `raw->'affected'` (migration 0003, applied locally). Withdrawn records are excluded. Task 5e done (uncommitted): `advisories/details.py` (`severity_of`, `references_of`), `advisories/records.py` (`lookup_id`), DRF `serializers.py`, `views.py`, `urls.py`, `rest_framework` in `INSTALLED_APPS` with an explicit open `REST_FRAMEWORK` block, routes under `/api/v1/`. Errors: 404 unknown ID, 400 bad version, 500 (`UnreadableRecordError`) for a record we can't read. Task 5 is complete.

Task 6 design agreed; 6a done (see `plan.md` Task 6). Routes: `/api/v1/lookup/{advisories/<id>,packages/pypi/<name>/<version>}/` (renamed, live) and `/api/v1/policy/{packages/pypi/<name>/<version>,packages (POST batch),advisories/<id>}/` (6c). URL names are `lookup-advisory` and `lookup-package`. Policy input is built from domain objects, never from a serialised response (that would be circular). Admin stores the Rego body only and the system prepends `package policies.<name>`. Every check reconciles OPA with Postgres first (fail closed, 503 if OPA is down). OPA 1.23.2 on an `internal: true` compose network joined only by `web` (no host port, no healthcheck). `matched` in responses gets trimmed.

Task 6b done (uncommitted): `policies` is in `INSTALLED_APPS`; `Policy` (slug name, description, body, enabled, updated_at); `rego.py` (pure: `full_rego`, `header`, `has_package_line`, `adjust_errors`, ids and packages); `services.py` (`validate_body` via scratch package, `reconcile` -> `SyncReport`); `forms.PolicyForm` (package-line check, then compile; OPA down refuses the save); `admin.PolicyAdmin` (name read-only once saved; `save_model`/`delete_model`/`delete_queryset` call reconcile through `transaction.on_commit`, warning via `messages` on failure); `clients.opa_session()`; `sync_policies` command; migrations 0001 and 0002 (seeds `block_malware`, `block_severe`, label-only severity). `OPA_URL` (required) and `OPA_TIMEOUT_SECONDS` (default 5) in settings, `.env`, `.env.example`, compose `x-app` and the Dockerfile collectstatic env. Deviation from the earlier agreement: admin hooks, not model signals (the warning needs the request; 6c's reconcile heals other writers).

Task 6c part 1 done (uncommitted): `matching_entries` now returns entries trimmed to the ranges that hit and the listed versions equal to the asked one (lookup `matched` shrinks too: django 3.0.6 209,770 -> 100,425 bytes, the rest is `primary` repeated inside `records`, references and summaries). `packages._finding` is now public `finding_for`. `records.lookup_groups(key)` gives the groups of the live records that go by an ID (matched empty; raises `RecordNotFoundError` for an unknown ID, returns `()` when every record is withdrawn). `policies/inputs.py`: frozen `PolicyInput` (`package` or None, `vulnerabilities`), `package_input(subject, groups)`, `advisory_input(groups)`, `.document()` for OPA; records use `id`/`source`, not `osv_id`/`prefix`. Agreed for the rest of 6c: a stored policy that won't compile fails every check with a 500 that names the policy (never skipped); reasons are returned as the policy gave them. Parts left: 2 evaluation service (reconcile once per request, `deny` per enabled policy, verdict models), 3 routes and error mapping.

Task 6c part 2 done (uncommitted): `policies/evaluation.py` (`prepare(client)` reconciles and returns the enabled names from `SyncReport.active`; `evaluate`, `check_package`, `check_advisory`; frozen `PolicyVerdict`, `PackageVerdict`, `AdvisoryVerdict`; reasons returned as written; policies in name order; no active policies means not blocked). `reconcile` raises `PolicyBrokenError(name, errors)` (a `RegoCompileError` subclass, rows adjusted to the author's text, logged with details) so every check fails and the name is known; a runtime error raises `PolicyFailedError(name)` (an `OpaEvaluationError` subclass). The API response gives the name only, the compile details stay in the log. `tests/policies/builders.py` holds `finding()` and `group()`; `fake_opa(store, denials)` now serves `/v1/data/policies/<name>/deny` (a `None` denial is OPA's 500). Part left: 3 routes and error mapping (400 bad version or body or batch over the cap, 404 unknown advisory, 503 `OpaUnavailableError`, 500 `PolicyBrokenError`/`PolicyFailedError`/unreadable record).

Task 6c part 3 done (uncommitted): `policies/api_errors.py` (`translated_errors(subject)` context manager: 400 `InvalidVersionError`, 404 `RecordNotFoundError`, 500 `UnreadableRecordError` for malformed records, 503 `PolicyEngineUnavailableError` for `OpaUnavailableError`, 500 `PolicyMisconfiguredError` with the policy name for `PolicyBrokenError`/`PolicyFailedError`), `policies/batch.py` (`PackageRequest`, `BatchError`, `BatchSummary`, `BatchResult`, `check_one`, `check_batch`; a bad version or non-PyPI ecosystem is an error entry, anything else fails the request), `policies/serializers.py`, `policies/views.py` (`package_policy`, `packages_policy`, `advisory_policy`; tests patch `policies.views.opa_session`), `policies/urls.py` included at `api/v1/policy/`. Names: `policy-package`, `policy-packages`, `policy-advisory`. Batch cap 100 via a `ListField(max_length=100)`. Verified live: django 3.0.6 blocked by `block_severe`, `nhmpy` 2.4.6 blocked by `block_malware` (MAL-2026-5302), OPA stopped gives 503 and restarting it recovers on the next request. `MAL-2026-21795` (argus-fim) is withdrawn, so use `nhmpy`/`MAL-2026-5302` for the MAL demo. 500 unit tests. Task 6d (docs, demo, optional extras) and 6e (browser Wasm preview) remain.

Task 6e (impact preview, the only part of the browser-Wasm idea that stayed; see `plan.md` for why Wasm was removed) done: `advisories/catalog.py` (`vulnerability_catalog()` -> frozen `CatalogEntry(group, packages)`, all live groups in key order, a record with an unreadable `affected` keeps its group and loses its package names), `policies/impact.py` (`preview_impact(client, body, entries, cap=, seconds=, clock=)`: unique `scratch/impact_<hex>`, strict, one `advisory_input([group])` per group, stops at the cap, at the deadline (partial result, `timed_out`) or at the end; `ImpactEvaluationError(vulnerability)` on a runtime error; always deletes the scratch policy), `preview_views.impact_view` (400 bad body or compile error with rows, 422 runtime error, 503 OPA down), admin route `policies_policy_preview_impact`, settings `POLICY_IMPACT_SECONDS` (20) and `POLICY_IMPACT_ROW_CAP` (100), the table in `preview.js` and the template. Measured on 19,466 groups: catalog 3.5 s, 0.8 ms per evaluation, full scan with no matches 18.5 s. 570 unit tests and 14 integration tests. Task 6 is complete; 6d's `?policy=` extra is dropped unless wanted.

Task 7 done (uncommitted): `ingestion/feed.py` (pure: `FeedEntry`, `MalformedFeedLine`, `parse_feed_line`, `changed_since`; ids must match `[A-Za-z0-9][A-Za-z0-9._:-]*`), `ingestion/osv_source.py` (`OsvSource` over an injected `httpx.Client`: `feed_lines`, `fetch_record`, `download_export`, `*_url`; `build_osv_http`), `ingestion/sync.py` (`sync_ecosystem`, `baseline_cursor`, `next_cursor`, `FetchFailure`, `SyncProblems`), `runs._bootstrap` shared by `ingest_zip` and the new `ingest_download`, `read_zip_records(source=)`, `jobs.run_download_ingest`/`run_sync`/`osv_source()`, `pypi_ingest` with `--zip | --sync | (none = download)`, settings `OSV_BASE_URL` and `OSV_TIMEOUT_SECONDS`, exceptions `NoBaselineError`, `FeedUnavailableError`, `RecordFetchError`, `ExportDownloadError`. Agreed: a failed record holds the cursor back to just before the oldest failure (never backwards), the run still succeeds with the skips in `run.error`; download has the same baseline guard as `--zip`; sequential fetching. Live: sync 1 published 34 (sink: 3 created, 30 updated, 1 unchanged), sync 2 published 1 (the tie), the real zip has 27,283 records and downloads in 1.3 s; Postgres now holds 27,283 advisories. 603 unit tests.

Task 8 done (uncommitted): `config/celery.py` + `config/__init__.py` (exports `celery_app`), `ingestion/tasks.py` (`sync_ecosystem_task`, registered as `ingestion.tasks.sync_ecosystem`, lock then `run_sync_job`, skips with a warning when the lock is held), `ingestion/locks.py` (`ecosystem_lock`, `lock_key`: session-level `pg_try_advisory_lock(crc32('ingest:<eco>'))`), `jobs.run_sync_job` (domain errors propagate) and `jobs.run_sync` (lock, then maps errors to `CommandError`, also `IngestAlreadyRunningError`), settings `CELERY_BROKER_URL` (required), JSON only, `CELERY_TASK_IGNORE_RESULT=True`, `CELERY_BEAT_SCHEDULE` (`sync-pypi`, 300 s, args `["PyPI"]`), compose `redis` (8.2.13-alpine, healthcheck), `celery-worker` (concurrency 2), `celery-beat` (`--schedule=/tmp/celerybeat-schedule`), `CELERY_BROKER_URL` in `.env`, `.env.example`, compose x-app and the Dockerfile collectstatic env, `updated_at` in the advisory admin list. Dropped from the plan on purpose (user asked if I was over-engineering): task retries (the next tick is the retry), a result backend, `django-celery-beat` (removed with `uv remove`), the stale-`running`-run cleanup (still a gap), a `publish_raw_record` command (the demo script is in the README). Live: runs 5 to 8 appeared exactly 5 minutes apart with no manual action; the CVE-added-later demo worked (lookup of `CVE-9999-0001` went from 404 to 200, the policy advisory view then listed two groups) and was reverted. 620 unit tests.

Task 9a done (uncommitted): `advisory_history` in ClickHouse, fed from `osv.processed` by `processed_queue` (group `osv-clickhouse-processed`, AvroConfluent) and the view `processed_to_advisory_history`; undecodable messages go to `kafka_errors` via `processed_errors`. `ReplacingMergeTree` ordered by `(ecosystem, osv_id, modified, processor_version)`, so query with `FINAL`. Keeps the full `payload` (ZSTD), skips `details`, adds `seen_at` and the Kafka position. Table only, no admin page (user's choice). Applied to the running stack by piping `init.sql` through `clickhouse-client -n`; a new consumer group read from the earliest offset (27,335 rows, 40 records with several versions already). Integration tests added to `tests/integration/test_clickhouse.py` (processed topic in the throwaway `Stack`).

Task 9b done (uncommitted): `django-prometheus` 2.5 (middleware only, no DB backends) and `prometheus-client` 0.27 added; `config/metrics_view.py` serves `/metrics` (`metrics` URL name): the merged multiprocess files (or the default registry when `PROMETHEUS_MULTIPROC_DIR` is unset) plus `ingestion/metrics.py` `IngestRunCollector` on a fresh registry per scrape (`osv_ingest_last_success_timestamp_seconds`, `osv_ingest_runs_total`, `osv_ingest_collector_up`; empty `describe()` so registering doesn't query). `policies/metrics.py` `OPA_REQUEST_SECONDS{operation}` wraps `OpaClient._send` (now `_send(operation, method, url)`). `config/gunicorn.py` replaces the CMD flags: sets `PROMETHEUS_MULTIPROC_DIR` before import, wipes it in `on_starting`, `mark_process_dead` in `child_exit`. Verified live: 4 scrapes identical with 2 workers. Agreed scope for the rest of Task 9: 9c processor and sink `prometheus_client` servers (labels by stage only), 9d Prometheus + pinned Kafka, Postgres (own `pg_monitor` role) and Celery exporters (worker events on, `-E`) + 2-3 rules, 9e Grafana (ClickHouse plugin via `GF_INSTALL_PLUGINS`, download accepted) with pipeline and API dashboards. `/metrics` stays open (known gap, accepted). 632 unit tests.

Gotcha (9b): `CollectorRegistry.register` calls `collect()` unless the collector has `describe()`; tests that patch a failure must read samples inside the patch, since collection happens on read.

Task 9c done (uncommitted): `ingestion/pipeline_metrics.py` (`BATCHES`, `CONSUMED`, `RESULTS{stage,result}`, `BATCH_SECONDS{stage}`; `measured(stage, handler)` wraps the handler and adds the outcome model's fields, `register_stage` creates series at zero, `serve_metrics(port, stage, outcome_type)` starts `start_http_server`). Wired in `jobs.py` (`_processor_handler`, `_sink_handler` with `measured` inside `_with_fresh_connection`, `run_*_job` call `serve_metrics`), setting `PIPELINE_METRICS_PORT` (default 9100, nothing published by compose). A failed batch counts nothing. Stages and `BatchOutcome`/`SinkOutcome` unchanged. 637 unit tests.

Task 9d done (uncommitted): compose `prometheus` (v3.17.0, port 9090, `prometheus_data`, config in `observability/prometheus/{prometheus.yml,rules.yml}`), `kafka-exporter` (danielqsj v1.12.0), `postgres-exporter` (v0.21.1, role `osv_monitor` with `pg_monitor`, created by `postgres/10-monitor-role.sh` from `POSTGRES_MONITOR_PASSWORD`, required in `.env`; idempotent, run by hand on an existing volume), `celery-exporter` (danihodovic 0.12.2; settings `CELERY_WORKER_SEND_TASK_EVENTS` and `CELERY_TASK_SEND_SENT_EVENT`). x-app sets `DJANGO_ALLOWED_HOSTS` to include `web` for Prometheus. Four rules: TargetDown, ConsumerLagGrowing (>1000 and rising 5m), NoSuccessfulSync (900 s), ServerErrorRatioHigh (5%). Dropped on purpose: custom advisory-lock query (`extend.query-path` is deprecated; IngestRun status covers it), scraping OPA (internal network). Verified live: all 7 targets up, rules healthy, Celery task events flowing. `tests/integration/test_prometheus.py` (targets, rules, series exist). 637 unit tests.

Gotchas (9d): a Kafka group appears in `kafka_consumergroup_lag` only once it has a committed offset (the two ClickHouse groups on empty topics are absent). Celery events need both settings, and beat's first tick after a restart is 5 minutes later (PersistentScheduler file is in `/tmp`, lost on recreate). Reset-offsets refuses while the service is up; stop it first, and wait for `compose up` to finish before stopping.

Task 9e done (uncommitted): compose `grafana` (grafana/grafana:12.4.17, port 3000, `grafana_data`, `GRAFANA_ADMIN_PASSWORD` required in `.env`, `GF_PLUGINS_PREINSTALL=grafana-clickhouse-datasource@4.25.0` needs internet on first start). `observability/grafana/provisioning/{datasources,dashboards}` and `observability/grafana/dashboards/{osv-pipeline,osv-api,osv-infra}.json` (hand-exported, `allowUiUpdates: false`, uids `prometheus` and `clickhouse` fixed). ClickHouse datasource: native port 9000 as the app's user (gap: should be read-only). Rule renamed `ConsumerLagGrowing` -> `ConsumerLagHigh` (>1000 for 5m): a rising-only rule can't fire for a stopped consumer on a quiet topic, found while planning the demo. `tests/integration/test_grafana.py` (dashboards exist, datasource health, every panel query runs through `/api/ds/query`). Task 9 complete. The dashboards were generated by a throwaway Python script (kept out of the repo): the JSON is the artifact.

Kafka row added to `osv-infra` (brokers up, groups with no members, members per group, messages/s and total by topic from `kafka_topic_partition_current_offset`). No "retained messages" panel: oldest offset stays 0 on compacted topics, so current minus oldest overstates. Not covered: broker JMX, Redis, ClickHouse (it has a built-in Prometheus endpoint), Schema Registry, OPA.

Gotchas (9e): stat panels without thresholds go red at 80 by default; use `colorMode: none`. Rate panels look empty after a short burst over a 3 h range. Celery `sent` is recorded under beat's hostname and `succeeded` under the worker's, so always `sum by (name)`. Headless-Chrome recipe worked for dashboards too (log in, `?kiosk&from=now-15m`, screenshot). With the sink stopped, the `postgres-sink` target goes down and `TargetDown` fires too: the integration test for targets fails by design then.

Next: Task 10 (docs). Offered and unanswered: a one-shot `init` compose service for `migrate` and `ensure_topics`; a read-only ClickHouse user for Grafana. Offered and unanswered: a one-shot `init` compose service for `migrate`, `ensure_topics`.

Open items / gaps: history only from when ClickHouse started reading, no admin page for it; GRADLE/DTSA ranks unconfirmed; `ensure_topics` doesn't reconcile existing topic config; killed runs stay `running`; `django-celery-beat` unused (decide in Task 8); dead-letter bytes only in Kafka, no re-drive, no batch-counter table, no ClickHouse migration tool; tombstones not special-cased; processor and sink have no healthchecks; fresh stack needs `migrate` + `ensure_topics` before the services (no init service yet); a new OSV schema release needs a vendored directory by hand.

## Gotchas (Task 5)

- pytest doesn't run Django's system checks, but `manage.py migrate` does: `GinIndex` needs `django.contrib.postgres` in `INSTALLED_APPS`. `tests/config/test_system_checks.py` runs them.
- PyPI feed has no `CVE-` records (0 of 27,280). CVEs are aliases only.
- pyrefly rejects `**headers` unpacked into `APIClient.get` (it could fill `follow`). Pass `HTTP_ACCEPT=` by name.
- ruff TRY003 flags an f-string built inside a `raise` call's arguments, even via a helper. Build the string before the `try`.
- Avro can't encode a string holding a lone surrogate (`UnicodeEncodeError`, which our serializer turns into `MessageSerialisationError`). `dead_letter()` replaces them with `?` in `error_message`, `error_detail` and `osv_id`, because a dead letter that can't be encoded would crash the stage on every replay. No real input was found that reaches this, so it's hardening.

## Decisions and gotchas (Task 6a)

- `opa run --server` has no `--capabilities` flag (only `build`/`check`/`eval`), so restricting built-ins isn't possible server-side. Isolation instead: OPA on an `internal: true` network (`policy`) with `web`. A generated capabilities file was deleted: nothing loads it, and it looked like OPA did.
- Docker doesn't publish ports from an internal network, so host tools can't reach OPA. Debug through `docker compose exec web python`. The client integration test starts its own throwaway OPA container (tag read from `docker-compose.yml`).
- The `-debug` OPA image's busybox has no `wget`/`nc`, so no healthcheck.
- OPA turns a runtime error in a rule (e.g. `1 / 0`) into *undefined* unless the query has `strict-builtin-errors=true`. `OpaClient.deny` always sends it. Undefined reads as "no denials", so without it a broken policy fails open.
- OPA compile errors: PUT returns 400 with `errors[].location.row`. A missing policy queries as `{}`. Eval errors and conflicts are 500.
- `policies` app has no `models.py`/`admin.py` yet (6b writes them) and isn't in `INSTALLED_APPS`. `web` image needs a rebuild for `httpx` before 6c.

## Decisions and gotchas (Task 6b)

- ModelForm runs model-field validators in `_post_clean`, after `clean()`. A check that must run before the OPA call has to be called from `clean()` itself, with `add_error`, which also excludes the field from model validation so the message isn't reported twice.
- Django's form `CharField` strips whitespace, so a body saved through the admin has no trailing newline. The seeds (written by migration) keep theirs. Reconcile compares exact text, so both are stable.
- `@contextmanager` functions are annotated `-> Generator[X]`; pyrefly flags `Iterator[X]` as deprecated.
- Tests with `transaction.on_commit` need `django_capture_on_commit_callbacks(execute=True)`. Data migrations run in the test database, so the two seeded policies exist in every `django_db` test: tests that count or reconcile call `Policy.objects.all().delete()` first.
- Policy tests use `tests/policies/fake_opa.py` (an in-memory OPA policy API; a body containing `BROKEN` fails to compile). Tests that exercise the form or admin patch `policies.forms.opa_session` and `policies.admin.opa_session`.
- `web` must be rebuilt for the `policies` app, `httpx` and `OPA_URL`; then `migrate` and `sync_policies`.

## Decisions and gotchas (Task 6e)

- A browser Wasm preview was built, verified in headless Chrome, then removed at the user's request when the edit page was cut down to the impact table. Nothing Wasm-related remains in the code, image or settings. The spike finding is kept in `plan.md`: Wasm hides runtime errors that the server's `strict-builtin-errors=true` reports, and `opa build` writes its errors to stdout.
- A strict-error test needs defined arguments: `1 / count(input.package.name)` over `package: null` is undefined, not an error. Use `1 / (count(input.vulnerabilities) - 1)` to trigger a real one.
- Gunicorn's 30 s worker timeout bounds the impact preview: catalog build (about 3.5 s) plus `POLICY_IMPACT_SECONDS`.
- Admin `get_urls` must put custom paths before `super().get_urls()`, or the admin's `<id>/` pattern swallows them.
- Headless check recipe: `npm install puppeteer-core` in a scratch directory, launch `/usr/bin/google-chrome` with `--no-sandbox`, log in as a throwaway superuser (delete it afterwards).

## Decisions and gotchas (Task 7)

- The feed's `modified` times have nanoseconds. `datetime.fromisoformat` truncates them to microseconds, which is what the records' `modified` carries, so the stop rule compares like with like.
- An empty sync (nothing newer) succeeds with `cursor_after` null. That doesn't move the baseline, because `baseline_cursor` reads the latest succeeded run that has a cursor.
- `OsvSource._url` uses `http.build_request(...).url`, so a mirror with a path prefix gets the same URL in `source` as in the request.
- The bootstrap guard says "from a zip" in its message even for a download. Left as is.
- `pypi_ingest` runs on the host (Kafka at `localhost:9094`), as before. Task 8 moves the sync into Celery.

## Decisions and gotchas (Task 8)

- Celery wraps our exceptions in `UnpickleableExceptionWrapper` because they take no arguments but pass a message to `Exception.__init__`, so `args` can't rebuild them. The traceback and message are still logged. Tests check `result.result.exc_cls_name`.
- pyrefly types `@shared_task` functions oddly (`.apply` reads as not callable). Tests run the task through `app.tasks["ingestion.tasks.sync_ecosystem"].apply(args=[...])`.
- Advisory lock tests use `connection.copy()` as a second session (standing in for another process); a lock is held until that session closes. `tests/ingestion/test_locks.py::hold_on_other_session` is the helper.
- `celery beat` writes a schedule file in its working directory; the `app` user can't write `/app/src`, so compose passes `--schedule=/tmp/celerybeat-schedule`.
- The demo changes stored data: publishing the upstream original afterwards is `stale` (older `modified`), so the revert must carry a later `modified`.
- Scheduled run 7 listed nothing, not even the tie at the cursor that every other run re-fetched. Unexplained and harmless (cursor unchanged); worth a look if it recurs.

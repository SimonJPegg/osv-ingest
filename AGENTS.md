# Agent Notes - OSV Ingestion Project

Pair-programming learning project. The user is new to security, Django, Avro and modern Kafka (has 5-year-old Kafka knowledge). Discuss, then build in small chunks, and explain the why. Stop after each task: demo, concepts, suggested commit message (`<message>`, imperative, no issue IDs). Never commit for the user. Keep README.md (for the user) and this file current after every task. The plan is `plan.md`; follow it task by task.

## Goal

Ingest OSV feeds through Kafka. By the end of the week: hit an endpoint and have a pull blocked by a CVE or MAL record, with an explanation (record, source, severity). Priorities: ingestion, policy management, observability. The user starts a Senior SE role on Cloudsmith's Sentinel product (Django stack).

## Stack

- Django + DRF, Postgres, Kafka (KRaft, single node), Confluent Schema Registry, Avro via `confluent-kafka` + `fastavro`
- Later: Celery + Redis (Task 8), OPA/Rego, ClickHouse
- No ECS. Everything runs through docker compose.

## Layout

```
src/config/           # Django project; settings read env, fail loudly; admin_mixins (ReadOnlyAdminMixin)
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

- Dead letters are data-quality failures nobody re-drives, so there is no `DeadLetter` table, no `dlq-sink` and no re-drive. Issues, dead letters and batch counters go to ClickHouse in Task 4b, as one `ingest_issues` table (`outcome` accepted/rejected) and a `sink_batches` table. Two Kafka topics stay, because the payloads differ (dead letters carry original bytes). `IngestRun` stays in Postgres: it is state, and holds the cursor.
- Measured before building: all 27,280 PyPI records are schema-valid under their declared version. Other findings (MAL has no severity, 157 records carry other ecosystems, four range shapes, 11 PYSEC with nothing to match) are in `plan.md` gaps, for Task 6 and matching.
- One `schema_invalid` issue per record (first error path and message, "(and N more)", capped at 300 chars). Version choice: declared, else closest older, else oldest; absent means 1.0.0 (OSV spec); garbage means newest.
- Issue key is the OSV ID. `ingest_issue/v1` is registered on `osv.issues-value` by `ensure_topics` (schema id 9 here). `ProcessorCodecs` fields are `check_schema` and `write_issue`. No processor version bump, because `osv.processed` output didn't change.
- Admin is read-only (`config/admin_mixins.py`): advisories rebuild from Kafka, and runs carry the cursor. whitenoise 6.12 with default (non-manifest) storage; `collectstatic` runs in the Dockerfile with dummy env on that one `RUN`.
- `jsonschema` 4.26 runs at about 1,700 records/s, so a full PyPI replay takes about 16 s of validation on top of the processor's 5.
- `settings.AVRO_SCHEMAS_DIR` now also locates `schemas/osv/`. The name is a small lie (Boy Scout candidate).

## Gotchas (Task 4)

- zsh ties the variable `path` to `PATH`. A `for path in ...` loop wipes the command search path (`command not found: curl`). Use another name.
- A Pydantic field named `validate` shadows the deprecated `BaseModel.validate`. pyrefly catches it. Use `check_schema`.
- jsonschema reports all unexpected properties as one `additionalProperties` error. Count errors, not properties, in tests.
- The OSV schema's `id` pattern allows known prefixes only, so `DEMO-*` IDs get a second error.
- A non-editable field (`auto_now`) in an admin inline's `fields` must also be in `readonly_fields`, or the form build fails.
- whitenoise warns when `STATIC_ROOT` doesn't exist. On the host nobody runs `collectstatic`, so pytest filters that warning.
- Running `ruff format` rewraps lines, so a scripted string edit written against the old text can stop matching. Re-read the file first.
- `DEMO-SCHEMA-1` (planted for the Task 4 demo) went through to Postgres. 27,281 advisories now. Compaction keeps it on the topics.

## Status

Done: Tasks 1-4. 27,281 advisories in Postgres (one is the `DEMO-SCHEMA-1` plant), rebuildable by truncating and rewinding `osv-postgres-sink`. 188 unit + 6 integration tests green.

Next: Task 4b: ClickHouse sink for issues, dead letters and batch counters (compose service, `ingest_issues`, `sink_batches`). Decide: Kafka engine reading Avro through the registry (verify first) or a Python consumer; how batch counters arrive; replay behaviour (`ReplacingMergeTree` or accept duplicates).

Open items / gaps: no per-record history; GRADLE/DTSA ranks unconfirmed; `ensure_topics` doesn't reconcile existing topic config; killed runs stay `running`; `django-celery-beat` unused (decide in Task 8); issues and dead letters only in Kafka until Task 4b, no re-drive; tombstones not special-cased; processor and sink have no healthchecks; fresh stack needs `migrate` + `ensure_topics` before the services (no init service yet); a new OSV schema release needs a vendored directory by hand.

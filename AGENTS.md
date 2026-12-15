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
src/config/           # Django project; settings read env, fail loudly
src/advisories/       # Django app: Advisory, AdvisorySource; services.store_advisory (upsert rule)
src/ingestion/        # Django app: IngestRun, sources, publish, runs, provisioning, avro, kafka,
                      #   loop (consume-until-stopped), processor, sink, dlq (dead_letter, to_dlq),
                      #   shutdown (stop_on_signals), jobs (real wiring), commands
src/osv_pipeline/     # pure Python, no Django/I/O: messages (RawRecord, ProcessedAdvisory, DeadLetter),
                      #   schema (OsvRecord), process(), ecosystems/<eco>.py (ProcessorSpec + version)
schemas/<type>/vN.avsc  # Avro contract; copied to /app/schemas; settings.AVRO_SCHEMAS_DIR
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

## Status

Done: Tasks 1-3. 27,280 advisories and 27,280 sources in Postgres (647 withdrawn, 12,182 MAL), rebuildable by truncating and rewinding `osv-postgres-sink`. 113 unit + 5 integration tests green.

Next: Task 4: sink `osv.dlq` into a `DeadLetter` table, `IngestIssue`, `SinkBatch`, admin for all of it, whitenoise; decide on a re-drive command.

Open items / gaps: no per-record history; GRADLE/DTSA ranks unconfirmed; `ensure_topics` doesn't reconcile existing topic config; killed runs stay `running`; admin unstyled until whitenoise (Task 4); `django-celery-beat` unused (decide in Task 8); dead letters only in Kafka until Task 4, no re-drive; tombstones not special-cased; processor and sink have no healthchecks; fresh stack needs `migrate` + `ensure_topics` before the services (no init service yet).

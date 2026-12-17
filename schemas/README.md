# schemas

We handle two different types of schema here.

| Folder | Kind | Describes |
|---|---|---|
| `raw_record/`, `processed_advisory/`, `ingest_issue/`, `dead_letter/` | Avro (`vN.avsc`) | Our own Kafka messages |
| `osv/<version>/schema.json` | JSON Schema | The records OSV sends us |

## Avro and the registry

Each topic has one value schema, registered under the subject `<topic>-value`.

| Topic | Schema | Key |
|---|---|---|
| `osv.raw.pypi` | `raw_record/v1` | OSV ID |
| `osv.processed` | `processed_advisory/v1` | `PyPI/<OSV ID>` |
| `osv.issues` | `ingest_issue/v1` | OSV ID |
| `osv.dlq` | `dead_letter/v1` | OSV ID, or the source topic, partition and offset when there isn't one |

Keys are plain strings, not Avro.

Every subject is set to `BACKWARD_TRANSITIVE`. A new schema has to be able to read data written with every earlier version, not only the last one. `osv.raw.pypi` and `osv.processed` are compacted and get replayed from the start, so a consumer can read older messages.

The serialiser is built with `auto.register.schemas: False`. A producer holding an unregistered schema fails instead of quietly publishing a new version. `ensure_topics` (run by the `init` container) is the only thing that registers. It also sets the compatibility level.

`timestamp-micros` is a `long` that the libraries turn into a `datetime`. ClickHouse reads it as `DateTime64(6)`.

Each `.avsc` has a Pydantic model in `src/messaging/messages.py`. A test fails if the two drift apart (`test_model_and_avsc_declare_the_same_fields`), and another round-trips every message through the real schema.

`AVRO_SCHEMAS_DIR` (in `settings.py`) points at this folder. The Dockerfile copies it to `/app/schemas`. It also locates `osv/`, so the name is lying to you!.

## How to check

```bash
curl localhost:8081/subjects                                  # the four subjects
curl localhost:8081/subjects/osv.raw.pypi-value/versions      # [1]
curl localhost:8081/config/osv.raw.pypi-value                 # BACKWARD_TRANSITIVE
curl localhost:8081/schemas/ids/1                             # the schema behind an ID
```

Decode a message with the registry image's console consumer:

```bash
docker compose exec schema-registry kafka-avro-console-consumer \
  --bootstrap-server kafka:9092 --topic osv.raw.pypi --from-beginning --max-messages 1 \
  --formatter-property schema.registry.url=http://localhost:8081 \
  --formatter-property print.key=true \
  --formatter-property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer
```

## OSV JSON Schemas

`osv/<version>/schema.json` is a copy of `validation/schema.json` from the [`ossf/osv-schema`](https://github.com/ossf/osv-schema) tag of the same name. All released versions are here. See [`osv/README.md`](osv/README.md).

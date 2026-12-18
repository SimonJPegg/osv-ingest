# osv-ingest

[![tests](https://github.com/SimonJPegg/osv-ingest/actions/workflows/tests.yml/badge.svg)](https://github.com/SimonJPegg/osv-ingest/actions/workflows/tests.yml)

Pulls vulnerability data from [osv.dev](https://osv.dev) through Kafka into Postgres, allows testing Rego policies against the pulled data.

## Why

This is a learning project. I wanted to build something using Django, Postgres, ClickHouse and Rego. It covers PyPI only. It's not production software. [Known gaps](#known-gaps) lists what's missing.

## Run it

You need Docker with compose, and [uv](https://docs.astral.sh/uv/). The first start downloads the OSV export (39 MB) and Grafana's ClickHouse plugin, so it needs an internet connection.

### 1. Configuration
```bash
cp .env.example .env
```

Replace every `change-me` in `.env` with a random value.

### 2. Check it's not broken :D

```bash
uv run --env-file .env ruff check . && uv run --env-file .env ruff format --check .
uv run --env-file .env pyrefly check
uv run --env-file .env pytest 
```

You can also run `uv run --env-file .env pytest -m integration ` but it needs the whole stack running.

### 3. Start the services

```bash
docker compose up -d --build --wait
```

A one-shot `init` container runs first. It applies the migrations, then creates the topics and registers the schemas. Everything that needs a table or a topic waits for it. It's safe to run again.

### 4. Load the data

```bash
uv sync
uv run --env-file .env python src/manage.py pypi_ingest
```

This runs outside a container, so Kafka is reached on `localhost:9094`.

### 5. Check the API

```bash
curl localhost:8000/api/v1/policy/packages/pypi/django/3.0.6/    # blocked by block_severe policy
curl localhost:8000/api/v1/policy/packages/pypi/nhmpy/2.4.6/     # blocked by block_malware policy
```

### 6. Create a user to get into the admin

```bash
docker compose run --rm web python manage.py createsuperuser
```


### Access

| What | Where |
|---|---|
| API and admin | http://localhost:8000 |
| Grafana (user `admin`, password `GRAFANA_ADMIN_PASSWORD`) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Schema Registry | http://localhost:8081 |
| Kafka (from the host) | `localhost:9094` |
| Postgres | `localhost:5432` |
| ClickHouse HTTP and native | `localhost:8123`, `localhost:9000` |

OPA has no host port. It sits on an internal network that only `web` joins.


### Start again from nothing

`docker compose down -v` wipes every volume. Then repeat the steps above. The superuser and Grafana's state go too.

## System overview

```mermaid
flowchart LR
    OSV[(osv.dev bucket)]

    subgraph app["One Django image, five processes"]
        WEB["web<br/>API + admin"]
        BEAT[celery-beat]
        WORKER["celery-worker<br/>runs the sync"]
        PROC[pypi-processor]
        SINK[postgres-sink]
    end

    REDIS[(Redis)]

    subgraph kafka["Kafka"]
        RAW[[osv.raw.pypi]]
        PROCESSED[[osv.processed]]
        ISSUES[[osv.issues]]
        DLQ[[osv.dlq]]
    end
    REG[Schema Registry]

    PG[(Postgres)]
    CH[(ClickHouse)]
    OPA["OPA<br/>isolated network"]

    subgraph obs["Observability"]
        EXP["kafka, postgres and<br/>celery exporters"]
        PROM[Prometheus]
        GRAF[Grafana]
    end

    OSV --> WORKER
    BEAT --> REDIS --> WORKER
    WORKER --> RAW
    RAW --> PROC
    PROC --> PROCESSED
    PROC --> ISSUES
    PROC --> DLQ
    PROCESSED --> SINK
    SINK --> PG
    SINK --> DLQ
    WORKER <--> PG

    ISSUES --> CH
    DLQ --> CH
    PROCESSED --> CH
    PROCESSED -."schemas for all four topics".-> REG

    WEB <--> PG
    WEB --> OPA
    WEB --> CH

    WEB --> PROM
    PROC --> PROM
    SINK --> PROM
    EXP --> PROM
    PROM --> GRAF
    CH --> GRAF
```

Data is pulled from the [osv.dev](https://osv.dev/) bucket via a Celery job. OSV records are loaded into Kafka, the processor checks them, and the sink stores them in Postgres. The web app reads Postgres and asks OPA whether a package is allowed. ClickHouse is fed with copies of the records, DLQ entries and ingestion issues for historical lookups.

### Components

| Component | What it does | Folder |
|---|---|---|
| **web** | Gunicorn serving the lookup and policy APIs, the admin and `/metrics` | [`src/config`](src/config/README.md) |
| **celery-beat, celery-worker, Redis** | Every five minutes, beat queues a sync on Redis and the worker runs it. | [`src/ingestion`](src/ingestion/README.md) |
| **pypi-processor** | Reads raw OSV records, checks them against the OSV JSON Schema, and writes a clean `ProcessedAdvisory`. Bad records go to the DLQ and caveats go to issues | [`src/stages`](src/stages/README.md) |
| **postgres-sink** | Reads processed advisories and upserts them. Idempotent. | [`src/stages`](src/stages/README.md) |
| **Kafka** | Single-node Kafka broker. Four topics: raw, processed, issues and the dead-letter queue | [`src/messaging`](src/messaging/README.md) |
| **Schema Registry** | Holds the Avro schemas needed for record ingestion| [`schemas`](schemas/README.md) |
| **Postgres** | Stores the advisories, the ingest cursor (`IngestRun`) and the Rego policies. | [`postgres`](postgres/README.md) |
| **ClickHouse** | Reads three topics itself (Kafka engine). Keeps every issue, every dead letter and every version of every advisory | [`clickhouse`](clickhouse/README.md) |
| **OPA** | Evaluates Rego. Holds nothing of its own. | [`src/policies`](src/policies/README.md) |
| **Prometheus, exporters, Grafana** | Metrics, provisioned dashboards and alert rules | [`observability`](observability/README.md) |


## Data flow

```mermaid
flowchart TD
    A["osv.dev records"]
    B["pypi_ingest, or the Celery sync<br/>checks the lock, reads the cursor"]
    C[["osv.raw.pypi<br/>key: OSV ID<br/>value: the record as sent, in an envelope"]]
    D["pypi-processor<br/>parse, validate against OSV schema"]
    E[["osv.processed<br/>key: PyPI/OSV ID<br/>value: top-level fields + original JSON"]]
    F[["osv.issues<br/>caveats on records that went through"]]
    G[["osv.dlq<br/>records that could not be handled"]]
    H["postgres-sink<br/>upsert in one transaction per batch"]
    I[("Postgres<br/>Advisory, AdvisorySource")]
    J[("ClickHouse<br/>ingest_issues, advisory_history")]
    K["lookup API<br/>match name and version, group, pick a primary"]
    L["policy API<br/>reconcile OPA, evaluate each policy"]
    M["verdict<br/>blocked, which policy, which record"]

    A --> B --> C --> D
    D --> E --> H --> I
    D --> F --> J
    D --> G --> J
    H -->|row the database rejects| G
    E --> J
    I --> K --> L --> M
```

Note:

- Every sync re-reads from the cursor, so a record that gains an alias arrives again with a later `modified` and the sink updates it. Nothing recomputes groups. The read side works them out from the stored aliases at query time.
- Each stage handles a batch, writes its output, waits for confirmation, then commits its offset to Kafka. A crash replays the batch (idempotent).
- A record that breaks the OSV schema  can still reach Postgres. Any caveats go to `osv.issues`. Only records the processor can't read at all become dead letters.

## API

### Lookup

| Route | Returns |
|---|---|
| `GET /api/v1/lookup/packages/pypi/<name>/<version>/` | Vulnerabilities that affect this version, one per group |
| `GET /api/v1/lookup/advisories/<id>/` | Every record that goes by this ID, and the packages they affect |

The package route returns `{package, vulnerabilities}`. Each vulnerability has an `id` (the CVE when the group has one), a `group`, the `primary` record and all `records` in the group. A record carries its source, rank, severity label and CVSS vectors, references and the version ranges that matched. A fixed version returns an empty list with a 200. Names are normalised (`Zope.Interface` is `zope-interface`) and versions are compared as PEP 440.

The advisory route accepts a CVE, GHSA, PYSEC or MAL ID, or an alias. It returns `{id, primary, packages, records}`. 

| Status | When |
|---|---|
| 200 | Found, or no match |
| 400 | Version isn't PEP 440 |
| 404 | Unknown advisory ID |
| 500 | A stored record couldn't be read. |

### Policy

| Route | Returns |
|---|---|
| `GET /api/v1/policy/packages/pypi/<name>/<version>/` | Would this version be blocked, and by which policy |
| `POST /api/v1/policy/packages/` | The same for 1 to 100 packages, with a summary |
| `GET /api/v1/policy/advisories/<id>/` | Which policies fire on the vulnerabilities behind this ID |

A package verdict:

```json
{
  "package": {"ecosystem": "PyPI", "name": "nhmpy", "version": "2.4.6"},
  "blocked": true,
  "policies": [
    {"name": "block_malware", "blocked": true,
     "reasons": [{"message": "malicious package", "record": "MAL-2026-5302", "vulnerability": "MAL-2026-5302"}]},
    {"name": "block_severe", "blocked": false, "reasons": []}
  ]
}
```

Reasons are whatever the Rego policy put in its `deny` set. The batch body is `{"packages": [{"ecosystem": "PyPI", "name": "...", "version": "..."}]}`. It returns `results` and a `summary` (`total`, `blocked`, `errors`, `by_policy`).

| Status | When |
|---|---|
| 200 | A verdict, blocked or not |
| 400 | Bad version, malformed body, empty list or more than 100 items |
| 404 | Unknown advisory ID |
| 500 | A stored policy doesn't compile or fails while running (the response names it), or a record couldn't be read |
| 503 | OPA is unreachable |

### Everything else

| Route | What |
|---|---|
| `/admin/` | Advisories, ingest runs and ClickHouse issues (read-only). Policies are editable, with a compile check on save and an impact preview |
| `/healthz` | Liveness.|
| `/metrics` | Prometheus metrics for the web app and the ingest runs |

## Known gaps

I might come back to fix these (he lied to himself)

- No authentication on the API or `/metrics`. Admin has the default Django login setup.
- OPA is isolated by network, not by capabilities. A policy author can still make OPA call the `web` container. Only admins write Rego.
- Grafana reaches ClickHouse as the app's own user so a Grafana admin can run any SQL there.
- We only ingest PyPI data. OSV has lots of other ecosystems I've not looked at.
- We don't handle versions that aren't PEP 440 compliant so they're not blocked.
- `advisory_history` only holds what ClickHouse has read since it was added, and nothing links a policy decision to the version it used.
- Dead letters are never re-driven.
- ClickHouse tables are created via a script and are un-managed.
- `ensure_topics` creates topics but won't change one that exists.
- A killed ingest run stays `running`, nothing cleans it up.
- The processor and sink have no healthchecks.

-- Applied once by the ClickHouse image on first start (it runs everything in
-- /docker-entrypoint-initdb.d). Every statement is CREATE ... IF NOT EXISTS, so it is
-- also safe to run by hand: create-if-missing only, it never alters a table.
--   docker compose exec -T clickhouse clickhouse-client --user osv --password ... -n < clickhouse/init.sql

CREATE DATABASE IF NOT EXISTS osv;
USE osv;

-- Queue tables: ClickHouse's Kafka engine is a consumer, not storage. It reads the
-- topic through the Schema Registry and hands rows to the materialized views below.
-- Columns omitted here (the dead letter's original bytes) are skipped when reading.
-- 'stream' error mode keeps a message it can't decode as a row with _error set,
-- instead of stalling the consumer.
CREATE TABLE IF NOT EXISTS issues_queue
(
    osv_id String,
    ecosystem String,
    stage String,
    reason String,
    detail String,
    occurred_at DateTime64(6, 'UTC'),
    ingest_run_id Nullable(Int64)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'osv.issues',
    kafka_group_name = 'osv-clickhouse-issues',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = 'http://schema-registry:8081',
    kafka_handle_error_mode = 'stream';

CREATE TABLE IF NOT EXISTS dlq_queue
(
    stage String,
    error_type String,
    error_message String,
    error_detail Nullable(String),
    source_topic String,
    source_partition Int32,
    source_offset Int64,
    osv_id Nullable(String),
    ecosystem Nullable(String),
    failed_at DateTime64(6, 'UTC')
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'osv.dlq',
    kafka_group_name = 'osv-clickhouse-dlq',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = 'http://schema-registry:8081',
    kafka_handle_error_mode = 'stream';

-- Every version of an advisory that passes through osv.processed. Postgres keeps only
-- the newest, and the compacted topic eventually keeps only the newest too, so this is
-- the one place older versions survive. History starts when this consumer first reads.
-- The record's `details` field is skipped: it is also inside `payload`.
CREATE TABLE IF NOT EXISTS processed_queue
(
    osv_id String,
    ecosystem String,
    modified DateTime64(6, 'UTC'),
    published Nullable(DateTime64(6, 'UTC')),
    withdrawn Nullable(DateTime64(6, 'UTC')),
    summary Nullable(String),
    schema_version Nullable(String),
    processor_version Int32,
    payload String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'osv.processed',
    kafka_group_name = 'osv-clickhouse-processed',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = 'http://schema-registry:8081',
    kafka_handle_error_mode = 'stream';

-- One table for both: an issue is an `accepted` record with a caveat, a dead letter
-- is a `rejected` one. Text columns use '' for "unknown" (ClickHouse's idiom). Numbers
-- that can be absent are Nullable, because 0 would be a real partition or offset.
CREATE TABLE IF NOT EXISTS ingest_issues
(
    occurred_at DateTime64(6, 'UTC'),
    outcome LowCardinality(String),
    stage LowCardinality(String),
    reason LowCardinality(String),
    detail String,
    osv_id String,
    ecosystem LowCardinality(String),
    ingest_run_id Nullable(Int64),
    -- Where a dead letter's failed message came from. Absent for issues.
    source_topic LowCardinality(String),
    source_partition Nullable(Int32),
    source_offset Nullable(Int64),
    -- Where this row was read from, so duplicates from a replay can be told apart.
    kafka_topic LowCardinality(String),
    kafka_partition UInt64,
    kafka_offset UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (outcome, stage, reason, occurred_at);

-- One row per version: the sink's own "same version" test is (ecosystem, osv_id,
-- modified, processor_version), so that is the key. ReplacingMergeTree drops rows with
-- an equal key during background merges, which absorbs replays and duplicate messages.
-- Until a merge has run duplicates can still show, so query with FINAL.
CREATE TABLE IF NOT EXISTS advisory_history
(
    ecosystem LowCardinality(String),
    osv_id String,
    modified DateTime64(6, 'UTC'),
    processor_version Int32,
    published Nullable(DateTime64(6, 'UTC')),
    withdrawn Nullable(DateTime64(6, 'UTC')),
    summary String,
    schema_version LowCardinality(String),
    payload String CODEC(ZSTD(3)),
    -- When ClickHouse first saw this version, which is not when OSV published it.
    seen_at DateTime64(3, 'UTC') DEFAULT now64(3),
    kafka_topic LowCardinality(String),
    kafka_partition UInt64,
    kafka_offset UInt64
)
ENGINE = ReplacingMergeTree
ORDER BY (ecosystem, osv_id, modified, processor_version);

-- Messages the Kafka engine couldn't decode, with their raw bytes.
CREATE TABLE IF NOT EXISTS kafka_errors
(
    seen_at DateTime DEFAULT now(),
    kafka_topic LowCardinality(String),
    kafka_partition UInt64,
    kafka_offset UInt64,
    error String,
    raw_message String
)
ENGINE = MergeTree
ORDER BY (kafka_topic, kafka_partition, kafka_offset);

CREATE MATERIALIZED VIEW IF NOT EXISTS issues_to_ingest_issues TO ingest_issues AS
SELECT
    occurred_at,
    'accepted' AS outcome,
    stage,
    reason,
    detail,
    osv_id,
    ecosystem,
    ingest_run_id,
    '' AS source_topic,
    CAST(NULL AS Nullable(Int32)) AS source_partition,
    CAST(NULL AS Nullable(Int64)) AS source_offset,
    _topic AS kafka_topic,
    _partition AS kafka_partition,
    _offset AS kafka_offset
FROM issues_queue
WHERE length(_error) = 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS dlq_to_ingest_issues TO ingest_issues AS
SELECT
    failed_at AS occurred_at,
    'rejected' AS outcome,
    stage,
    error_type AS reason,
    if(isNull(error_detail), error_message, concat(error_message, ' (', error_detail, ')')) AS detail,
    ifNull(osv_id, '') AS osv_id,
    ifNull(ecosystem, '') AS ecosystem,
    CAST(NULL AS Nullable(Int64)) AS ingest_run_id,
    source_topic,
    source_partition,
    source_offset,
    _topic AS kafka_topic,
    _partition AS kafka_partition,
    _offset AS kafka_offset
FROM dlq_queue
WHERE length(_error) = 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS issues_errors TO kafka_errors AS
SELECT _topic AS kafka_topic, _partition AS kafka_partition, _offset AS kafka_offset,
       _error AS error, _raw_message AS raw_message
FROM issues_queue
WHERE length(_error) > 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS dlq_errors TO kafka_errors AS
SELECT _topic AS kafka_topic, _partition AS kafka_partition, _offset AS kafka_offset,
       _error AS error, _raw_message AS raw_message
FROM dlq_queue
WHERE length(_error) > 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS processed_to_advisory_history TO advisory_history AS
SELECT
    ecosystem,
    osv_id,
    modified,
    processor_version,
    published,
    withdrawn,
    ifNull(summary, '') AS summary,
    ifNull(schema_version, '') AS schema_version,
    payload,
    _topic AS kafka_topic,
    _partition AS kafka_partition,
    _offset AS kafka_offset
FROM processed_queue
WHERE length(_error) = 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS processed_errors TO kafka_errors AS
SELECT _topic AS kafka_topic, _partition AS kafka_partition, _offset AS kafka_offset,
       _error AS error, _raw_message AS raw_message
FROM processed_queue
WHERE length(_error) > 0;

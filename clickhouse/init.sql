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

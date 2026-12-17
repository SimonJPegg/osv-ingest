# ClickHouse

`init.sql` creates everything: three Kafka-engine queue tables, three materialized views that fill the real tables, and a table for messages it couldn't decode.

| Table | Fed from | Holds |
|---|---|---|
| `ingest_issues` | `osv.issues` and `osv.dlq` | One row per issue (`accepted`) or dead letter (`rejected`) |
| `advisory_history` | `osv.processed` | One row per version of every advisory |
| `kafka_errors` | all three topics | Messages ClickHouse couldn't decode, with their raw bytes |

## Things that weren't obvious

### Queue tables are consumers, not storage

A table with `ENGINE = Kafka` reads a topic through a consumer group. It stores nothing. A materialized view takes each batch it reads and inserts it into a normal table, and the view is what does the reading.

`kafka_format = 'AvroConfluent'` plus the registry URL makes ClickHouse read the schema ID in each message and fetch the schema.

`timestamp-micros` becomes `DateTime64(6)` and `["null", X]` becomes `Nullable(X)`. 

Columns the table doesn't list are skipped, which is how a dead letter's original bytes and a processed advisory's `details` are left out.

### `kafka_handle_error_mode = 'stream'`

By default a message ClickHouse can't decode stalls the consumer. In `stream` mode it arrives as a row with the virtual columns `_error` and `_raw_message` set. Each view has a `WHERE length(_error) = 0` and a twin with `> 0` that writes to `kafka_errors`.


### `ReplacingMergeTree` and `FINAL`

`MergeTree`'s background merges keep every row. `ReplacingMergeTree` collapses rows with an equal sort key.  Until the `part`s are merged, duplicates can occur, use `FINAL` to strip them, e.g.

```sql
SELECT modified, seen_at, withdrawn, summary FROM advisory_history FINAL
WHERE osv_id = 'GHSA-2m34-jcjv-45xf' ORDER BY modified;
```

### Column types

- `LowCardinality(String)` for text with few distinct values. It stores a dictionary and a small code per row.
- `''` versus `Nullable`. Text uses an empty string for unknown, which is ClickHouse's idiom. Numbers that can be absent are `Nullable`
- `CODEC(ZSTD(3))` ClickHouse compresses every column on disk. The default codec is LZ4, A column can name its own. 


### Settings

| Setting |  What it does |
|---|---|
| `ulimits nofile` | ClickHouse opens a file per data part and per connection, and the default is too low |


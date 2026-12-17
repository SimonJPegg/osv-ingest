# observability

Prometheus (http://localhost:9090) scrapes seven targets every 15 seconds. Grafana (http://localhost:3000, user `admin`, password `GRAFANA_ADMIN_PASSWORD`) shows three dashboards, **OSV pipeline**, **OSV API** and **OSV infrastructure**, provisioned from the files here.

**Dashboards are read-only.** A change made in the browser is lost on restart. Export the JSON from the UI and save it over the file.

## What we watch and why

| Metric | Why it matters |
|---|---|
| `kafka_consumergroup_lag` | The main health signal for the processor, the sink and ClickHouse's groups |
| `kafka_consumergroup_members` | A group with no members is a stopped consumer.|
| `kafka_topic_partition_current_offset` | Its rate is write throughput per topic |
| `osv_pipeline_consumed_messages_total` | Messages a stage read. Flat while lag grows means stuck |
| `osv_pipeline_results_total{result}` | What a stage did: `processed`, `issues`, `dead_lettered`, `created`, `updated`, `unchanged`, `stale`. A jump in `dead_lettered` means bad input |
| `osv_pipeline_batch_seconds` | Time per batch, consume to commit. A creeping p95 is a slow database or broker |
| `osv_ingest_last_success_timestamp_seconds` | When the last sync succeeded. Freshness is `time()` minus this |
| `osv_ingest_runs_total{status}` | Runs by status. Failures mean the feed or Kafka is struggling |
| `django_http_responses_total_by_status_total` | Responses by status. The 5xx share drives an alert |
| `django_http_requests_latency_seconds_by_view_method` | Latency per endpoint. The policy check is the slow one, because it calls OPA |
| `osv_opa_request_seconds{operation}` | Every call to OPA, by `put_policy`, `delete_policy`, `list_policies` or `deny`. A rising `deny` points at a policy |
| `pg_stat_user_tables_seq_scan` and `idx_scan` | A sequential scan on `advisories_advisory` means a query isn't using its GIN index |
| `pg_stat_user_tables_n_dead_tup` | Rows replaced but not yet vacuumed. Climbs when the sink updates a lot |
| `pg_stat_database_blks_hit` and `blks_read` | Cache hit ratio. Misses go to disk |
| `pg_stat_activity_count` | Connections by state. A pile of `idle in transaction` means something holds a transaction open |
| `celery_worker_up`, `celery_queue_length` | 0 workers means no sync. A growing queue means the worker is behind |
| `celery_task_succeeded_total`, `celery_task_failed_total` | Sync outcomes. One task every 5 minutes is the heartbeat |

The pipeline dashboard also queries ClickHouse for issues and dead letters by reason, and for advisory history. Those panels are empty on a clean feed.

## Alert rules

No Alertmanager, so these show only in the Prometheus Alerts tab.

| Rule | Fires when | Why |
|---|---|---|
| `TargetDown` | A scrape has failed for 2 minutes | Everything else needs the target to answer |
| `ConsumerLagHigh` | Lag above 1,000 for 5 minutes | A healthy consumer clears a 500-message batch in under a second |
| `NoSuccessfulSync` | No successful run for 15 minutes | The sync runs every 5 |
| `ServerErrorRatioHigh` | More than 5% of responses are 5xx for 5 minutes | The API is failing |

# Metrics contract

One set of metric names for golang-basics and nodejs-basics: an alert or a
dashboard written against one works against the other. This file is the
contract; a new or renamed metric changes it first (here and in the sibling
repo). Where the Go implementation lives is in the last column.

## Rules

- **Prometheus names.** Base units in the name (`_seconds`, `_bytes`),
  counters end in `_total`. No milliseconds anywhere.
- **Label names** come from one list: `method`, `route`, `status`, `target`,
  `outcome`, `topic`, `result`, `operation`, `check`, `critical`, `client`,
  `state`, `event`, `event_type`, `reason`, `integration`, `scope`, `task`,
  `kind`, `from`, `to`, `level`, `cache`, `provider`, `version`, `revision`.
  In Go, a process that puts two instances of one library on one registry
  adds a const label of its own where it registers them
  (`prometheus.WrapRegistererWith`, around every instance, not only the
  second); the libraries' READMEs use `pool` (Postgres), `cache` (Valkey),
  `store` (S3), `producer` (Kafka) and `client` (the HTTP and gRPC clients).
- **Bounded label values**, from code or config, never from a request:
  `method` is a standard method or `_OTHER`; `route` the template
  (`/tasks/{id}`), `unmatched` when none matched; `status` the code sent, 499
  when the client went away first; a Kafka `topic` a configured name (a
  `^regex` subscription match is `other`); an outbound `target` a configured
  name (an unknown one is an error, never a label).
- **Latency buckets** (seconds): `.001 .0025 .005 .01 .025 .05 .1 .25 .5 1
  2.5 5 10` for HTTP server and client, the gRPC client and the database; Kafka adds `30 60`;
  the cache starts at `.0001` and ends at `.5`.
- **What the broker or a server measures better is not collected in the
  app**: consumer-group lag (the broker: Redpanda `/public_metrics`, or
  kafka-exporter / Burrow for Kafka), Postgres and Valkey server state
  (postgres-exporter, valkey-exporter). The services report what only the
  client sees: its pool, its latencies by operation, its own send buffer,
  its view of the brokers.
- **No number twice.** A metric that is the sum or the copy of another is not
  exported (the outbox's publish counter is the producer's; the consumer's
  "applied" total is the sum of its per-type counter).

## HTTP server — `libs/httpx` (API listener; the admin listener is not instrumented)

| Metric | Type | Labels |
| --- | --- | --- |
| `http_requests_total` | counter | `method, route, status` |
| `http_request_duration_seconds` | histogram (classic + native) | `method, route` |
| `http_requests_in_flight` | gauge | — |
| `http_unhandled_errors_total` | counter | — (a recovered panic, answered 500) |
| `http_rate_limited_total` | counter | `scope` (global, client) — requests answered 429 by the server's own limit; only with `HTTP_RATE_*` set |
| `background_panics_total` | counter | `task` — panics recovered in a background task (`Server.Guard`; in Node an error that escaped `guardBackground`, where the process then stops itself) |

## HTTP client — `libs/resilient-http-client` (registered by the service that uses it)

| Metric | Type | Labels |
| --- | --- | --- |
| `http_client_requests_total` | counter | `target, method, outcome` (`2xx`…`5xx`, or `timeout`, `connection`, `redirect`, `circuit_open`, `rate_limited`, `bulkhead_full`, `shutdown`, `canceled`, `invalid`) |
| `http_client_request_duration_seconds` | histogram | `target, method` |
| `http_client_retries_total` | counter | `target` |
| `http_client_circuit_breaker_state` | gauge | `target` (0 closed, 1 open, 2 half-open) |
| `http_client_retry_budget_exhausted_total` | counter | `target` — retries refused because the retry budget was spent |
| `http_client_circuit_breaker_transitions_total` | counter | `target, from, to` (`closed`, `open`, `half_open`) |

Go only (a feature the Node client does not have):
`http_client_bulkhead_in_flight{target}`,
`http_client_bulkhead_rejected_total{target}` (and with them the outcomes
`bulkhead_full` and `redirect`). Node only: the outcome `deadline_exceeded`
(the caller's budget ran out before an answer). Both count one request per
logical **call** — the outcome of its last attempt and the duration of the
whole call, retries and local waits included; the repeats are in
`http_client_retries_total`.

## gRPC client — `libs/grpcx` (registered by the service that uses it)

| Metric | Type | Labels |
| --- | --- | --- |
| `grpc_client_requests_total` | counter | `target, method, outcome` (the status code in lower case — `ok`, `unavailable`, `deadline_exceeded`, …, `canceled` spelt as in the HTTP client — or `circuit_open`; a code gRPC does not define is `unknown`, and so is a call that panicked) |
| `grpc_client_request_duration_seconds` | histogram | `target, method` |
| `grpc_client_retries_total` | counter | `target` |
| `grpc_client_circuit_breaker_state` | gauge | `target` (0 closed, 1 open, 2 half-open) |
| `grpc_client_circuit_breaker_transitions_total` | counter | `target, from, to` (`closed`, `open`, `half_open`) |

One per **call**, not per attempt: gRPC retries below the instrumented layer,
and a stream is one call, counted when it ends. `method` is the full gRPC
method (`/pkg.Service/Method`) — from generated code, so bounded.

## Postgres — `libs/pgx` (client side only)

| Metric | Type | Labels |
| --- | --- | --- |
| `db_pool_connections` | gauge | `state` = `idle` \| `in_use` (Go adds `constructing`) |
| `db_pool_max_connections` | gauge | — |
| `db_query_duration_seconds` | histogram | `operation` |
| `db_query_errors_total` | counter | `operation` |

`operation` is a constant per call site (`pgx.WithOperation(ctx,
"tasks.create")`), else the statement's keyword from an allowlist, else
`other`. Go only (pgxpool counts these): `db_pool_acquires_waited_total`,
`db_pool_acquire_wait_seconds_total`, `db_pool_acquires_canceled_total`.

In Go a `SendBatch` and a `CopyFrom` are one observation each (`batch` /
`copy` when the call site is not named), and `begin`, `commit`, `rollback`,
`savepoint`, `release` are always under their keyword, never under the call
site's name: `operation="tasks.create"` counts the statements of the unit,
not the transaction around them.

In Go a call through `db.Conn` / `db.InTx` that fails before it has a
connection (pool exhausted until the deadline, pool closed) counts in
`db_query_errors_total` under its operation (`begin` for an `InTx`) with no
observation in `db_query_duration_seconds`: while a pool is exhausted the
errors of an operation can outnumber its observations.

## Kafka — `libs/kafka` (same names for both Go providers)

| Metric | Type | Labels |
| --- | --- | --- |
| `kafka_producer_records_total` | counter | `client, topic, result` (`ok`, `queue_full`, `unavailable`, `not_provisioned`, `fatal`, `rejected`, `unknown`) |
| `kafka_producer_send_duration_seconds` | histogram | `client, topic` |
| `kafka_consumer_records_total` | counter | `topic, result` (`ok`, `retried`, `dead_lettered`, `failed`) |
| `kafka_consumer_handler_duration_seconds` | histogram | `topic` |
| `kafka_consumer_commit_errors_total` | counter | — |
| `kafka_consumer_assigned_partitions` | gauge | — |
| `kafka_consumer_rebalances_total` | counter | `event` (`assigned`, `revoked`, `lost`) |
| `kafka_client_brokers_up` | gauge | `client` |
| `kafka_client_request_errors_total` | counter | `client` |
| `kafka_producer_queue_bytes`, `kafka_producer_queue_max_bytes` | gauge | — |

`client` is `producer` or `consumer`: the consumer's dead-letter publishes
are producer sends with `client="consumer"` and the DLQ topic as `topic`
(there is no separate DLQ counter — `kafka_consumer_records_total{result=
"dead_lettered"}` is it). Go only: `kafka_client_info{client,provider}`,
`kafka_consumer_fetch_errors_total`. Go with librdkafka: the
`kafka_client_*{client="consumer"}` series are refreshed only between
batches (the statistics arrive inside a poll) and are absent while one batch
takes longer than three statistics periods (at least a minute).

**Lag** comes from the broker: locally
`redpanda_kafka_consumer_group_lag_sum{redpanda_group}` / `_lag_max`
(`enable_consumer_group_metrics: [group, partition, consumer_lag]`,
docker/deps.yml).

## S3 — `libs/s3`, `@base/s3` in Node (client side only)

| Metric | Type | Labels |
| --- | --- | --- |
| `s3_request_duration_seconds` | histogram | `operation` (`put`, `get`, `head`, `list`, `delete`, `head_bucket`, `create_bucket`, `create_upload`, `upload_part`, `complete_upload`, `abort_upload`) |
| `s3_request_errors_total` | counter | `operation` |

The duration is the whole call, the client's retries included — the number
`S3_OP_TIMEOUT` is set against; buckets as Kafka's (up to 60 s: a multipart
part). A missing key on `get` / `head` and an object over the caller's read
limit on `get` are answers, not errors; a missing bucket is an error.

## Outbox — `services/tasks/internal/outbox` (computed once per relay pass, never per scrape)

| Metric | Type |
| --- | --- |
| `outbox_pending` | gauge |
| `outbox_dead` | gauge |
| `outbox_oldest_age_seconds` | gauge (0 when empty) |

## Cache — `libs/valkey`, `CacheAside` of `@base/cache` in Node

| Metric | Type | Labels |
| --- | --- | --- |
| `cache_lookups_total` | counter | `result` = `hit` \| `miss` \| `error` |
| `cache_command_duration_seconds` | histogram (Go) | `operation` = `get` \| `set` \| `del` \| `publish` |
| `cache_command_errors_total` | counter (Go) | `operation` |

Node reports the connection instead of the commands:
`valkey_client_connected`, `valkey_client_errors_total`,
`valkey_client_reconnects_total`.

## Two-level cache — `libs/tiercache`, `TierCache` of `@base/cache` in Node (an in-process L1 in front of the cache above)

Every series carries `cache` = the cache's configured name. In Go its L2
commands are the `cache_*` series above.

| Metric | Type | Labels |
| --- | --- | --- |
| `tiercache_reads_total` | counter | `cache`, `result` = `fresh` \| `stale` (both L1) \| `l2` \| `load` \| `stale_error` \| `not_found` \| `error` |
| `tiercache_refreshes_total` | counter | `cache`, `result` = `ok` \| `error` \| `dropped` |
| `tiercache_invalidations_total` | counter | `cache`, `scope` = `key` \| `all` (L1 emptied after the subscription reconnected) |
| `tiercache_l2_bypassed_total` | counter | `cache` — lookups that skipped L2 while its breaker was open |
| `tiercache_circuit_breaker_state` | gauge (Go) | `cache` — the L2 breaker: 0 closed (also when it is switched off), 1 open, 2 half-open |
| `tiercache_l1_oversize_total` | counter | `cache` — entries too large for L1 (served from L2) |
| `tiercache_l1_bytes` | gauge | `cache` — bytes L1 holds, bounded by the configured capacity: in Go what the store reports (`offheap`: mapped so far; `onheap`: the whole of it, allocated at construction), the encoded size of the entries (kept decoded on the heap) in Node |

## Health, build, runtime

| Metric | Type | Labels |
| --- | --- | --- |
| `health_check_up` | gauge (1/0) | `check, critical` |
| `diag_dumps_total` | counter | `kind` (crash, memory, flight), `result` (uploaded, spooled, failed) — post-mortem artifacts, [DIAGNOSTICS.md](DIAGNOSTICS.md); Go only |
| `health_check_duration_seconds` | histogram (Go) | `check` |
| `build_info` | gauge (1) | `version, revision` — no `service` (the scrape adds it), no runtime version (`go_info` has it) |
| `app_integration_enabled` | gauge (1/0) | `integration` |
| `log_dropped_total` | counter | `level` — records the log sampler dropped |
| `trace_retro_buffer_bytes` | gauge | — bytes of the retroactive sampling buffer in use (`libs/otelx/retro`; Go only) |
| `trace_retro_buffer_capacity_bytes` | gauge | — bytes it was allocated with: its limit |
| `trace_retro_buffer_spans` | gauge | — unsampled spans waiting for a trigger |
| `trace_retro_buffer_horizon_seconds` | gauge | — time between the oldest and the newest span kept: how far back a trigger reaches |
| `trace_retro_spans_total` | counter | `outcome` (kept, exported, evicted, unencodable, undecodable) |
| `trace_retro_triggers_total` | counter | `outcome` (accepted, repeated, rate_limited) |

Go runtime and process: the client_golang defaults (`go_*`, `process_*`:
CPU, RSS, open / max file descriptors, start time) plus
`go_sched_latencies_seconds` (histogram: how long a runnable goroutine waited
for a thread — Go's counterpart of Node's event-loop delay).

Node runtime and process: the same `process_*` names plus `nodejs_*` (heap
used / total / limit, external memory, event-loop delay and utilization, GC
by kind) and `nodejs_container_memory_limit_bytes` — the cgroup limit the
V8 heap limit is checked against at boot (Go moves its own soft limit
instead: [RUNTIME.md](RUNTIME.md)).

## Service-specific

| Metric | Service |
| --- | --- |
| `consumer_events_total{event_type}`, `consumer_duplicates_total`, `consumer_events_rejected_total{reason}` | consumer |
| `heartbeat_beats_total` | heartbeat |
| `ingest_batches_total{outcome}` (`kafka`, `archive` — the sink that confirmed first; `no_sink`, `overloaded`, `canceled`), `ingest_in_flight_bytes`, `ingest_in_flight_max_bytes`, `ingest_kafka_skipped_events_total{reason}` (`circuit_open`, `busy`) | ingest |
| `ingest_archive_batches_total{result}` (`ok`, `failed`), `ingest_archive_events_total{result}` (`ok`, `failed`, `refused`), `ingest_archive_stored_bytes_total` | ingest |
| `ingest_sink_circuit_breaker_state{target}` (`kafka`, `archive`; 0 closed, 1 open, 2 half-open), `ingest_sink_circuit_breaker_transitions_total{target,state}` | ingest |
| `ingest_compaction_passes_total{result}`, `ingest_compaction_partitions_total{result}`, `ingest_compaction_events_total{result}` (`written`, `duplicate`), `ingest_compaction_objects_total{result}` (`merged`, `quarantined`), `ingest_compaction_last_success_timestamp_seconds`, `ingest_compaction_oldest_failed_hour_age_seconds` | ingest (`MODE=compact`) |

What to alert on for ingest (not yet in `rules.yml`): `ingest_batches_total{outcome="no_sink"}`
rising (clients are being told to retry); a sink's breaker state ≥ 1 for more
than a few minutes; `ingest_archive_events_total{result=~"failed|refused"}`
rising (events with no archive copy from that pod — they are in Kafka);
`ingest_in_flight_bytes` near its max (429s next);
`time() - ingest_compaction_last_success_timestamp_seconds` past a few
intervals; any `ingest_compaction_objects_total{result="quarantined"}`.
The share of `outcome="archive"` is the share of traffic answered at archive
latency: near zero while Kafka is healthy.

## Alerts

[`docker/observability/rules.yml`](../docker/observability/rules.yml):
HighErrorRatio, HighP99Latency, HttpUnhandledErrors, ServiceDown,
ReadinessCheckFailing, OptionalDependencyDegraded, KafkaConsumerLagHigh
(broker metric), KafkaDeadLettering, OutboxStuck (oldest age), OutboxDeadEvents,
DbPoolSaturated, DbPoolStarved (Go: waited acquires). The e2e suite checks
that every name the rules and the dashboards read is on a live `/metrics`; the
broker's own names and the error-only counters (no series before the first
error) are listed explicitly in `e2e/observability_test.go`.

## Dashboards

[`docker/observability/dashboards/`](../docker/observability/dashboards),
provisioned into Grafana, the same layout in nodejs-basics:

- **golang-basics** (`golang-basics-overview`): RED by service (requests/s,
  5xx and 4xx ratio, p50/p95/p99) → HTTP by route → client-side dependencies
  (DB pool saturation and waits, query p95 and errors by operation, cache) →
  Kafka and outbox (records by result, send/handle p95, the broker's
  consumer-group lag, oldest outbox age, pending/dead) → up, readiness checks,
  running versions. Thresholds are the alerts'.
- **golang-basics — runtime** (`golang-basics-runtime`): process CPU, RSS,
  file descriptors against the limit, uptime and restarts; goroutines and
  threads, heap against the next GC target and GOMEMLIMIT, allocation rate,
  GC pauses and cycles, scheduler latency, GOMAXPROCS / GOGC, Go version.

Both take `$datasource`, `$service` and `$instance` and filter every query
by them; windows are `$__rate_interval`; services are keyed by the scrape's
`service` label, never `job`. `TestDashboards_Lint` (e2e, static) enforces
those three. Exemplars: the services expose them (trace_id on the HTTP
latency histogram, OpenMetrics), but VictoriaMetrics single-node does not
store them, so the panels do not ask for them; a Prometheus backend with
`--enable-feature=exemplar-storage` plus the commented datasource setting in
`docker/observability/grafana-datasources.yml` turns them on.

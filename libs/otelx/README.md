# otelx

`otelx.Init` configures an OTLP/HTTP tracer provider and W3C propagators.
`libs/httpx` records server spans and trace IDs in logs and exemplars; data
libraries record client spans. With `OTEL_ENABLED=false`, Init installs only
propagators and a no-op provider.

## Usage

```go
otelCfg, err := otelx.LoadConfig("TASKS_")
if err != nil { … }
otelCfg.ServiceName, otelCfg.Version = "tasks", httpx.Version
tel, err := otelx.Init(ctx, otelCfg, logger)
if err != nil { … }
defer tel.Stop() // exports what is buffered, within five seconds

srv, err := httpx.NewServer(cfg, logger,
    httpx.WithTracerProvider(tel.TracerProvider), httpx.WithPropagator(tel.Propagator))
```

(`example_test.go` is this snippet, compiled.)

Call `Init` before building the clients whose instrumentation should record
spans: the instrumentation libraries capture the global provider when they
are constructed.

**Shutdown.** `defer tel.Stop()` flushes without honoring cancellation, using
the context deadline or a five-second fallback. Errors are logged and returned
because spans may be lost. Later unsampled log lines use `trace_unsampled_id`.
Nil or zero `Telemetry` is a no-op.

`Config.Validate()` reports what `Init` refuses — a negative queue, batch,
timeout or trigger rate, a sampling ratio outside `[0, 1]`, an endpoint that
is a URL or has no port, half of an mTLS pair, a certificate file that cannot
be read (with export on over TLS) — by the name of the environment key.
`LoadConfig` and `Init` call it; a service that loads the config as a section
of its own (`httpx.LoadYAML`) calls it from its `Validate`, which is what
`--check-config` runs. A key this package no longer reads is named by
`Config.RetiredKeys()`; `LoadConfig` and `httpx.LoadYAML` refuse an
environment that still sets one. Every error about the configuration matches
`otelx.ErrConfig` with `errors.Is`.

A `Config` built in code needs only what differs from the defaults: a zero
field is "not set" — except `SamplerRatio`, whose zero samples no root. Its
default of 1.0 is applied where a config is loaded (`LoadConfig`,
`httpx.LoadYAML`), so a `Config` built by hand sets `SamplerRatio: 1` to
sample.

## Signals: traces here, metrics in Prometheus

Only traces go through OpenTelemetry. Metrics are Prometheus-native and
scraped from each service's admin listener (`libs/httpx.Metrics` plus the
libs' collectors); `otelx` installs no meter provider, so the OTel meters of
the instrumentation libraries stay no-ops. Logs are plain JSON on stdout with
the trace ids in them (see `httpx.NewLogger`).

## Export

- **OTLP/HTTP** to `host:port` (default `localhost:4318`, path `/v1/traces`),
  avoiding the gRPC dependency. A URL or missing port is rejected.
- **TLS by default.** A CA bundle replaces system roots; a client certificate
  and key enable mTLS. `INSECURE=true` is for a local collector.
- **Headers and batching** are configurable; headers remain secret. Export
  failures are rate-limited in logs and do not affect the service.
- **Only `Config` controls the exporter.** Standard unprefixed exporter
  variables are overridden. Resource attributes, SDK span limits, experimental
  switches, and HTTP proxy variables retain their normal effects.

## Sampling: head in the service, tail in the collector

There are two places to decide which traces are kept, and they are not
interchangeable.

**Head sampling** occurs at trace start. Roots use `OTEL_TRACES_SAMPLER_RATIO`;
children inherit the parent's flag. On an internet-facing edge,
`OTEL_TRACES_REDRAW_REMOTE_PARENT=true` instead draws a new decision and drops
untrusted `tracestate`, preventing clients from forcing traces while preserving
trace IDs.

A valid debug token forces sampling and adds `dbg=1`. Servers follow remote
marks only with `DEBUG_TRACE_TRUST_REMOTE=true`; otherwise they remove them.
Head sampling cannot know which requests will fail, hence the retroactive
buffer below.

## Retroactive sampling: the trace of a failure the ratio dropped

`libs/otelx/retro` records unsampled spans in a fixed arena while preserving
the downstream unsampled flag. A warn or error log line triggers export of that
trace and all its later spans; `Init` binds the logger.

```text
{"level":"INFO","msg":"loading task","trace_unsampled_id":"4bf9…","span_id":"…"}   ← no trace to link to yet
{"level":"WARN","msg":"store is slow","trace_id":"4bf9…","span_id":"…"}            ← this line exported it
{"level":"INFO","msg":"task stored","trace_id":"4bf9…","span_id":"…"}
```

`trace_id` is a link — a log viewer opens the trace from it — so only a
trace that is exported carries it: sampled, or triggered. The id of any
other trace is logged as `trace_unsampled_id`: the lines of one request are
still found together, and a `trace_id` never opens an empty page.

**Budget and cost.** Spans are encoded into bounded byte rings with a capped
string dictionary. `OTEL_RETRO_TRIGGERS_PER_SECOND` limits export bursts;
negative `OTEL_RETRO_BUFFER_MIB` disables buffering. An empty arena consumes
address space but little resident memory until written, while Go's heap limit
still counts its full capacity. Encoding allocates nothing per span after warmup.

**Limits.**

- The past is not guaranteed: a span that left the arena before the trigger
  is gone. `trace_retro_buffer_horizon_seconds` shows how far back a trigger
  reaches; size the buffer so that it is longer than a slow request.
- The trigger is local. The services behind this one saw "not sampled" and
  keep their spans in their own buffers; their lines carry the same id as
  `trace_unsampled_id`. `Telemetry.Retro` is where a bus between services
  would plug in: `Trigger(traceID)` exports a trace another service asked
  for, `OnLocalTrigger` reports what this one triggered.
- A restart loses the arena.

Metrics (`Telemetry.Collectors()`, [docs/METRICS.md](../../docs/METRICS.md)):
`trace_retro_buffer_{bytes,capacity_bytes,spans,horizon_seconds}`,
`trace_retro_spans_total{outcome}`, `trace_retro_triggers_total{outcome}`.

**Tail sampling** is decided in the OpenTelemetry Collector, when a trace is
*over*: the collector holds the spans of a trace for a while, then keeps the
whole trace or drops it. The repository ships that configuration,
[`docker/observability/otel-collector.yml`](../../docker/observability/otel-collector.yml):

| Kept | Policy | Knob (collector environment) |
| --- | --- | --- |
| always | a span in status ERROR anywhere in the trace | — |
| always | the trace took longer than the threshold | `OTEL_TAIL_SLOW_THRESHOLD_MS` (`500`) |
| always | a span has the attribute `debug.subject`, any value | — |
| a share | everything else | `OTEL_TAIL_SAMPLING_PERCENTAGE` (`1`) |

`OTEL_TAIL_DECISION_WAIT` (`10s`) is how long a trace is held before the
decision, `OTEL_TAIL_NUM_TRACES` (`50000`) how many are held at once.

`debug.subject` is the handle for an investigation: a service sets it on a
span for the tenant or the user being looked at —
`span.SetAttributes(attribute.String("debug.subject", tenantID))` — and every
trace of theirs is kept while everybody else's stay at the baseline share.

Two requirements:

1. **Head-sample at 1.0.** The collector cannot keep traces it never receives.
   A lower head ratio discards some errors and slow traces before tail sampling.
2. **Each collector needs the whole trace.** Replicas behind a plain load
   balancer each see fragments. Use one collector or a stateless
   `loadbalancing` tier with `routing_key: traceID`. `OTEL_TAIL_DECISION_WAIT`
   must also exceed the slowest trace plus batch delay.

Tail sampling also costs memory in the collector (every trace is held for
the wait) and adds the wait to the time a trace takes to appear in the
backend.

[`integration/`](integration) runs that configuration file in a real
collector, fed through `otelx.Init`, and asserts each line of the table —
and rule 1.

## Resource

Every span carries `service.name`, `service.version`,
`service.instance.id` (the hostname, i.e. the pod name),
`deployment.environment.name` (when set), host, container id, process and
runtime attributes, the SDK's own, and whatever `OTEL_RESOURCE_ATTRIBUTES`
adds. An empty `ServiceName` falls back to `OTEL_SERVICE_NAME` and then the
SDK's `unknown_service:<exe>`.

## Configuration

With prefix `TASKS_` (YAML keys for `httpx.LoadYAML` in brackets):

| Variable                                         | Default          | Meaning                                         |
| ------------------------------------------------ | ---------------- | ----------------------------------------------- |
| `TASKS_OTEL_ENABLED` (`enabled`)                 | `false`          | export traces                                   |
| `TASKS_OTEL_SERVICE_NAME` (`service_name`)       | *(service sets)* | resource `service.name`                         |
| `TASKS_OTEL_SERVICE_VERSION` (`service_version`) | *(service sets)* | resource `service.version`                      |
| `TASKS_OTEL_DEPLOYMENT_ENVIRONMENT` (`deployment_environment`) | *(empty)* | resource `deployment.environment.name` |
| `TASKS_OTEL_EXPORTER_OTLP_ENDPOINT` (`endpoint`) | `localhost:4318` | collector `host:port`, OTLP over HTTP; a URL, or a host without a port, is refused |
| `TASKS_OTEL_EXPORTER_OTLP_INSECURE` (`insecure`) | `false`          | plaintext HTTP instead of TLS                   |
| `TASKS_OTEL_EXPORTER_OTLP_HEADERS` (`headers`)   | *(none)*         | `k=v,k=v` request headers (secret)              |
| `TASKS_OTEL_EXPORTER_OTLP_CERTIFICATE` (`ca_certificate`) | system roots | CA bundle (PEM) of the collector       |
| `TASKS_OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE` (`client_certificate`) | *(none)* | client certificate (PEM), mTLS |
| `TASKS_OTEL_EXPORTER_OTLP_CLIENT_KEY` (`client_key`) | *(none)*     | client key (PEM), mTLS                          |
| `TASKS_OTEL_EXPORTER_OTLP_TIMEOUT` (`export_timeout`) | `10s`       | per-export request timeout                      |
| `TASKS_OTEL_TRACES_SAMPLER_RATIO` (`sampler_ratio`) | `1.0`         | head sampling ratio in `[0, 1]`; `0` samples no root (a `Config` built in code has no default: its zero is `0`); keep 1.0 under tail sampling |
| `TASKS_OTEL_TRACES_REDRAW_REMOTE_PARENT` (`redraw_remote_parent`) | `false` | `true` on an internet-facing edge: ignore a remote parent's sampled flag (draw at the ratio) and drop its `tracestate`. `LoadConfig` / `LoadConfigFrom` refuse an environment that sets `TASKS_OTEL_TRACES_TRUST_REMOTE_PARENT`, the key this one replaced with the opposite sense; `httpx.LoadYAML` refuses it too, in the file (unknown key) and in the environment (`Config.RetiredKeys`) |
| `TASKS_OTEL_RETRO_BUFFER_MIB` (`retro.buffer_mib`) | `16`          | retroactive sampling buffer, MiB, allocated at start; negative = off (`0` is read as "not set") |
| `TASKS_OTEL_RETRO_TRIGGERS_PER_SECOND` (`retro.triggers_per_second`) | `50` | traces a warn / error line may export a second; negative is refused |
| `TASKS_OTEL_BSP_SCHEDULE_DELAY` (`batch_timeout`) | `5s`            | batch flush interval                            |
| `TASKS_OTEL_BSP_MAX_QUEUE_SIZE` (`max_queue_size`) | `2048`         | spans buffered before dropping                  |
| `TASKS_OTEL_BSP_MAX_EXPORT_BATCH_SIZE` (`max_export_batch_size`) | `512` | spans per export request             |

The standard, unprefixed `OTEL_RESOURCE_ATTRIBUTES` and `OTEL_SERVICE_NAME`
are honoured for the resource as well; the unprefixed exporter variables are
not ([Export](#export) has the list).

## Tests

`telemetry_test.go` is the telemetry contract: a real `httpx` server with the
real SDK behind `testx.Recorder`, the real logger into `testx.LogBuffer` and
the real Prometheus registry, asserting that the span (name, kind, parent,
`http.route`, `http.response.status_code`, error status on 5xx), the log lines
(`trace_id`/`span_id`/`request_id`, access-log fields) and the metrics
(`route` label, `trace_id` exemplar, promlint-clean) describe the same
request. `otelx_test.go` covers config loading and validation, TLS setup,
the resource and the throttled error handler; `exporter_test.go` runs `Init`
against an `httptest` collector — the CA file as the trust store, headers,
queue and batch sizes, the ambient `OTEL_EXPORTER_OTLP_*` variables, and
shutdown (a refusing collector, a cancelled context);
`sampler_test.go` the head-sampling policy
(roots, children, the untrusted remote parent, forced traces);
`retro_pipeline_test.go` the buffer and the debug trace through the provider
`Init` builds, the real logger and two real servers. In `retro/`: the rings
against a model (a property test), the codec (round trip of every field,
every truncation, a fuzz target), and the processor — conservation of spans
under concurrent offers and triggers, zero allocations per span, a heap that
does not grow. [`integration/`](integration) (a
module of its own, container-backed) covers the path from `Init` through the
shipped collector configuration: what tail sampling keeps, and a warn line
bringing an unsampled trace to VictoriaTraces through the real exporter. A separate
collector fixture proves the exporter's client certificate on an mTLS receiver
and its export timeout through a black-holing Toxiproxy.

```sh
just test
just lint
```

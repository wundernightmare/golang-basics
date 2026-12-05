# resilience

Shared resilience primitives for [`resilient-http-client`](../resilient-http-client)
and [`grpcx`](../grpcx). Pure logic with injected clocks; no I/O, metrics, or logging.

| Type | What it is |
| --- | --- |
| `Breaker` | closed / open / half-open over a sliding failure ratio; CAS transitions, lock-free admission |
| `RetryBudget` | retries capped at `min_retries + ratio × requests` over a sliding window. A retry is granted while the retries in the window are *below* that bound, so the bound is rounded up: with a ratio above 0, one request in the window is enough for one retry — at one request per window every request can be retried |
| `Backoff` | the delay before retry N: exponential from an initial value, capped, with equal jitter (in `[d/2, d]`) — the schedule of the Kafka consumer and of the tasks outbox relay |
| `Jitter` | a TTL spread uniformly over ±10%, so entries cached together do not expire together |
| `ErrOpen` | the rejection: what `Breaker.Do` returns, and what a client's own "circuit open" error wraps, so `errors.Is(err, resilience.ErrOpen)` works over any of them |

```go
b, err := resilience.NewBreaker(resilience.DefaultBreakerConfig(), time.Now, onChange)
// err: what cfg.Validate() reports; b is nil, without an error, when the policy is not Enabled()

grant, ok := b.Allow()
if !ok { /* reject: the dependency is down */ }
// … send …
b.Record(grant, resilience.OutcomeFailure) // exactly once per granted ticket
```

`Do` is `Allow` and `Record` in one, and keeps "exactly once" on every way
out of the request:

```go
err := b.Do(func() resilience.Outcome {
	resp, sendErr = send()
	return classify(resp, sendErr) // Success, Failure or Ignored
})
if errors.Is(err, resilience.ErrOpen) { /* rejected: send was not called */ }
```

If the function panics, the request is recorded as a failure and the panic
goes on to the caller. With bare `Allow` / `Record` that is the caller's job
(`defer`): half-open has no deadline, so a probe that is never recorded keeps
its slot and the breaker admits nothing more until the process restarts.

A state mirrored somewhere (a gauge) is written through `Mirror`, from the
`onChange` hook and once at start. Transitions notify concurrently and
possibly out of order, so the hook's `to` may already be stale; `Mirror`
reads the state and calls the setter under one lock, so the last write is the
latest state:

```go
set := func(s resilience.State) { gauge.Set(float64(s)) }
b, err = resilience.NewBreaker(cfg, time.Now, func(from, to resilience.State) { b.Mirror(set) })
b.Mirror(set) // the series exists before the first transition; a nil breaker reports closed
```

**Breaker semantics.** Closed counts requests and failures in
`breaker.window`; with at least `breaker.min_requests` and failures ≥
`breaker.failure_ratio`, it opens. After `breaker.open_timeout` it admits
exactly `breaker.half_open_probes` probes: all must succeed to close it, any
failure re-opens it. Three outcomes: `OutcomeSuccess`, `OutcomeFailure`, and
`OutcomeIgnored` — the request says nothing about the dependency (the caller
cancelled, a local limit rejected it) and, for a probe, gives its slot back.
Every transition starts a new generation and a ticket carries the one it was
admitted in, so a result that arrives late can never decide a newer state.

A nil `*Breaker` / `*RetryBudget` admits everything: "disabled" needs no
branch at the call site. What counts as a failure — an HTTP status, a gRPC
code, a timeout — is the client's decision, not this package's.

`BreakerConfig` provides the same five keys under each owner's prefix. Owners
set defaults before loading. `Validate` reports all invalid values, including
NaN; `NewBreaker` applies the same validation.

`failure_ratio: 0` disables the breaker: `Enabled` is false and `NewBreaker`
returns nil. Presets supply defaults without overriding an explicit zero;
owners that require a breaker reject this configuration.

The clocks are injected and must not be nil; each is read once at
construction. The sliding windows count the time elapsed since that reading
(`time.Time.Sub`), not a calendar position: with `time.Now` that is the
monotonic clock, so setting the wall clock forward or back neither empties a
window nor keeps stale counts in it. Any instant works — before 1970 or
beyond what `UnixNano` can express.

## Tests

Examples (`breaker_test.go`, `budget_test.go`) fix one path each, with a fake
clock. `property_internal_test.go` states the rules for every path
([rapid](https://pgregory.net/rapid) draws the sequences and shrinks a
failing one): the breaker as a state machine — legal transitions only,
nothing admitted while open, the half-open probe slots, late results
changing nothing; the sliding window against a model that keeps every event;
the retry budget granting exactly what its rule allows. Mutation testing
(`.gremlins.yaml`) checks that the two together notice a wrong comparison.

A failed property prints the sequence and a `-rapid.failfile` to replay it;
`-rapid.checks=5000` searches longer.

## Develop

```sh
just test          # go test ./...
just test-verbose  # + race detector
just bench         # Allow/Record under contention
just mutate libs/resilience   # from the repo root; thresholds in .gremlins.yaml
```

// Package resilient provides per-target HTTP timeouts, rate limits,
// concurrency limits, circuit breaking, and budgeted retries.
//
// One [Client] serves the whole process. Each request names its target:
//
//	cfg, err := resilient.ParseYAML(yamlBytes) // or resilient.DefaultConfig("billing")
//	c, err := resilient.New(cfg, resilient.WithLogger(log), resilient.WithRegisterer(reg))
//	defer c.Shutdown(ctx)
//
//	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://billing.internal/v1/invoices/42", nil)
//	resp, err := c.SendWithRetry("billing", req)
//	switch {
//	case err == nil:
//		defer resp.Body.Close() // status < 400; closing releases the slot
//	case errors.Is(err, resilient.KindCircuitOpen):
//		// the dependency is down; fail fast
//	}
//
// # Order of an attempt
//
// The caller's context bounds the whole request. Each attempt has its own
// timeout covering breaker admission, limiter and bulkhead waits, tracing,
// transmission, and reading or closing the response body.
//
// # Failures
//
// The breaker counts 5xx, timeouts, connection errors, and caller deadlines
// reached at the dependency. It ignores 4xx, caller cancellation, and local
// rejection; 429 may be retried. Only probes from the current half-open
// generation affect the breaker.
//
// # Limits
//
// No caching, request coalescing, fallbacks, hedging, adaptive concurrency, or
// per-request policy override. Non-idempotent retries require Idempotency-Key.
// Cross-host redirects require allow_cross_host_redirects.
package resilient

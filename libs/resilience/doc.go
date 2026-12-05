// Package resilience provides [Breaker], [RetryBudget], [Backoff], and [Jitter]
// for consistent outbound policies. Late breaker results cannot affect newer
// states. The package performs no I/O, metrics, or logging; callers define
// failures and inject clocks.
package resilience

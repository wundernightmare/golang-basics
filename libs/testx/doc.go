// Package testx records OpenTelemetry spans, slog output, and Prometheus
// metrics; generates unique dependency names; provides a controllable local DNS
// server; and detects leaked goroutines with [Main].
//
// Container and schema-validation helpers live in separate modules to limit
// dependencies. Import all testx packages from _test files only.
package testx

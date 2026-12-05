// Package otelx configures OpenTelemetry tracing with OTLP/HTTP and W3C
// propagation. Call [Init] at startup and defer [Telemetry.Stop]. Services opt
// in by importing this package and setting OTEL_ENABLED; otherwise Init installs
// propagators and a no-op provider. Metrics use Prometheus, not OpenTelemetry.
package otelx

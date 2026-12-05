package kafka

import (
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const instrumentationName = "github.com/wundernightmare/golang-basics/libs/kafka"

// Option configures a [Producer] or a [Consumer].
type Option func(*options)

type options struct {
	tp   trace.TracerProvider
	prop propagation.TextMapPropagator
	lazy bool
}

// WithLazyConnect skips NewProducer's boot check and connects on first send.
// Use only when another sink must keep the service running during an outage;
// sends fail with [KindUnavailable] until brokers recover.
func WithLazyConnect() Option {
	return func(o *options) { o.lazy = true }
}

// WithTracerProvider sets the provider the publish / process spans come
// from. Without it the global provider (otel.GetTracerProvider, installed by
// otelx.Init) is used — the OpenTelemetry convention for instrumentation.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(o *options) { o.tp = tp }
}

// WithPropagator sets the propagator that writes / reads the trace context in
// record headers. Without it the global one (otel.GetTextMapPropagator) is used.
func WithPropagator(p propagation.TextMapPropagator) Option {
	return func(o *options) { o.prop = p }
}

// telemetry is what a client traces with, resolved once at construction.
type telemetry struct {
	tracer trace.Tracer
	prop   propagation.TextMapPropagator
}

func applyOptions(opts []Option) options {
	var o options
	for _, opt := range opts {
		opt(&o)
	}

	return o
}

func newTelemetry(opts []Option) telemetry {
	o := applyOptions(opts)

	if o.tp == nil {
		o.tp = otel.GetTracerProvider() // a delegating proxy: picks up a later otelx.Init too
	}

	if o.prop == nil {
		o.prop = otel.GetTextMapPropagator()
	}

	return telemetry{tracer: o.tp.Tracer(instrumentationName), prop: o.prop}
}

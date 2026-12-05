package otelx

import (
	"encoding/binary"
	// nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- random trace sampling is not cryptographic
	"math/rand/v2"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/wundernightmare/golang-basics/libs/httpx"
)

// sampler follows the parent's sampling decision; roots use the configured
// ratio. With RedrawRemoteParent, untrusted remote parents get a fresh decision
// and lose tracestate, preventing callers from forcing sampling. Their trace ID
// remains intact. Local parents are always followed.
//
// [httpx.ForceTrace] forces sampling and propagates the debug mark. With
// recordUnsampled, dropped spans are recorded for retro without changing the
// propagated sampling decision.
type sampler struct {
	root            sdktrace.Sampler
	trustRemote     bool
	recordUnsampled bool
	description     string
}

func newSampler(cfg Config, recordUnsampled bool) sdktrace.Sampler {
	root := sdktrace.TraceIDRatioBased(cfg.SamplerRatio)

	description := "ParentBased{root:" + root.Description()
	if cfg.RedrawRemoteParent {
		description += ",remote:redrawn"
	}

	if recordUnsampled {
		description += ",unsampled:recorded"
	}

	return sampler{
		root: root, trustRemote: !cfg.RedrawRemoteParent, recordUnsampled: recordUnsampled,
		description: description + "}",
	}
}

func (s sampler) Description() string { return s.description }

func (s sampler) ShouldSample(params sdktrace.SamplingParameters) sdktrace.SamplingResult {
	result := s.decide(params)
	if s.recordUnsampled && result.Decision == sdktrace.Drop {
		result.Decision = sdktrace.RecordOnly
	}

	return result
}

func (s sampler) decide(params sdktrace.SamplingParameters) sdktrace.SamplingResult {
	parent := trace.SpanContextFromContext(params.ParentContext)
	untrusted := !s.trustRemote && parent.IsRemote()

	// What the new span inherits: nothing from a parent that is not there or
	// not trusted.
	var state trace.TraceState
	if parent.IsValid() && !untrusted {
		state = parent.TraceState()
	}

	switch {
	case httpx.TraceForced(params.ParentContext):
		// A value that cannot be inserted is a programming error in the
		// constants; the trace is sampled either way.
		if marked, err := state.Insert(httpx.DebugTraceStateKey, httpx.DebugTraceStateValue); err == nil {
			state = marked
		}

		return sdktrace.SamplingResult{Decision: sdktrace.RecordAndSample, Tracestate: state}
	case !parent.IsValid():
		return sdktrace.SamplingResult{Decision: s.root.ShouldSample(params).Decision}
	case untrusted:
		redrawn := params
		redrawn.TraceID = randomTraceID()

		return sdktrace.SamplingResult{Decision: s.root.ShouldSample(redrawn).Decision}
	case parent.IsSampled():
		return sdktrace.SamplingResult{Decision: sdktrace.RecordAndSample, Tracestate: state}
	default:
		return sdktrace.SamplingResult{Decision: sdktrace.Drop, Tracestate: state}
	}
}

// randomTraceID is an id for a draw at the ratio: decide hands it to the root
// sampler only, and the span keeps the id it had.
func randomTraceID() trace.TraceID {
	var id trace.TraceID

	binary.BigEndian.PutUint64(id[:8], rand.Uint64()) //nolint:gosec // G404: a sampling draw, not a secret
	binary.BigEndian.PutUint64(id[8:], rand.Uint64()) //nolint:gosec // G404: a sampling draw, not a secret

	return id
}

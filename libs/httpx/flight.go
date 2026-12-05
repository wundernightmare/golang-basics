package httpx

import (
	"bytes"
	"context"
	"net/http"
	"runtime/trace"
	"time"
)

// The flight recorder keeps a bounded runtime/trace window for diagnosing slow
// requests and memory pressure. DIAG_FLIGHT_RECORDER enables it; a dump sink or
// DIAG_DUMP_DIR is also required. Snapshots are rate-limited by
// DIAG_FLIGHT_COOLDOWN and can be opened with go tool trace. Only one recorder
// can run per process.

const (
	dumpKindFlight = "flight"
	flightFile     = "flight.trace"
)

// startFlight starts the recorder when DIAG_FLIGHT_RECORDER asks for one; the
// caller (diagnostics.start) starts the watcher that serves the requests right
// after. flightOn is raised only once the runtime accepted the recorder, so
// requestFlight never queues a request nobody will read.
func (d *diagnostics) startFlight(ctx context.Context) (stop func()) {
	if !d.cfg.DiagFlightRecorder {
		return func() {}
	}

	recorder := trace.NewFlightRecorder(trace.FlightRecorderConfig{
		MinAge:   d.cfg.DiagFlightMinAge,
		MaxBytes: uint64(d.cfg.DiagFlightMaxBytes), //nolint:gosec // G115: Validate rejects a negative DIAG_FLIGHT_MAX_BYTES
	})
	if err := recorder.Start(); err != nil {
		d.log.WarnContext(ctx, "diagnostics: flight recorder not started", "err", err.Error())

		return func() {}
	}

	d.flight = recorder
	d.flightOn.Store(true)

	return func() {
		d.flightOn.Store(false)
		recorder.Stop()
	}
}

// requestFlight queues a snapshot without blocking the request. It returns
// false when no recorder is active or another snapshot is pending.
func (d *diagnostics) requestFlight(reason string) bool {
	if !d.flightOn.Load() {
		return false
	}

	select {
	case d.flightRequests <- reason:
		return true
	default:
		return false
	}
}

// snapshotFlight runs on the watcher: it writes the recorder's window out and
// ships it, unless the last snapshot is younger than the cooldown.
func (d *diagnostics) snapshotFlight(ctx context.Context, reason string) {
	if d.flight == nil {
		return
	}

	now := d.now()
	if !d.lastFlight.IsZero() && now.Sub(d.lastFlight) < d.cfg.DiagFlightCooldown {
		return
	}

	d.lastFlight = now

	var window bytes.Buffer
	if _, err := d.flight.WriteTo(&window); err != nil {
		d.dumps.WithLabelValues(dumpKindFlight, dumpFailed).Inc()
		d.log.ErrorContext(ctx, "diagnostics: flight recorder snapshot failed", "reason", reason, "err", err.Error())

		return
	}

	d.log.WarnContext(ctx, "diagnostics: execution trace captured", "reason", reason, "bytes", window.Len())
	d.deliver(ctx, artifact{
		kind: dumpKindFlight, at: now.UTC(), name: now.UTC().Format(dumpStamp) + "-" + flightFile,
		body: window.Bytes(), contentType: contentPprof,
	})
}

// CaptureFlightTrace requests a snapshot with a service-defined reason for the
// log. It returns false when no recorder is active or a snapshot is pending;
// the cooldown still applies.
func (s *Server) CaptureFlightTrace(reason string) bool { return s.diag.requestFlight(reason) }

// flightTrigger asks for a snapshot when a request took too long. NewServer
// puts it in front of entry — it is the one middleware that wraps the whole
// chain — so the time it measures is the whole request.
func (s *Server) flightTrigger(next http.Handler) http.Handler {
	threshold := s.cfg.DiagFlightSlowRequest

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		defer func() {
			if time.Since(start) >= threshold {
				s.diag.requestFlight("slow request: " + r.Method + " " + r.URL.Path)
			}
		}()

		next.ServeHTTP(w, r)
	})
}

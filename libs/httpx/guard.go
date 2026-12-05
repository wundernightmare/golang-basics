package httpx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
)

// ErrPanic is in the chain of the error [Server.Guard] returns for a task
// that panicked.
var ErrPanic = errors.New("panic")

// Guard recovers a background-task panic, logs its stack, increments
// background_panics_total{task}, and returns an error wrapping [ErrPanic].
// Coordinate that error through errgroup to drain and stop the process. Never
// resume a panicked task. name must be a constant metric label.
func (s *Server) Guard(name string, ctx context.Context, task func(context.Context) error) func() error {
	return func() (err error) {
		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}

			s.Metrics.backgroundPanics.WithLabelValues(name).Inc()
			s.log.LogAttrs(ctx, slog.LevelError, "panic in background task",
				slog.String("task", name), slog.Any("panic", recovered), slog.String("stack", string(debug.Stack())))

			err = fmt.Errorf("httpx: background task %q: %w: %v", name, ErrPanic, recovered)
		}()

		return task(ctx)
	}
}

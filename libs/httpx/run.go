package httpx

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"
)

// Worker is a background task that runs next to the server: a relay, a
// janitor, a batch writer. Name is its background_panics_total{task} label —
// a constant, never derived from input.
type Worker struct {
	Name string
	Run  func(ctx context.Context) error
}

// RunWith runs the server and workers until cancellation or failure, returning
// the first error. The server drains before worker contexts are cancelled so
// in-flight requests can finish dependent work.
//
// Workers run under [Server.Guard]. A nil return stops only that worker; after
// shutdown, context.Canceled is ignored. Workers must stop within
// HTTP_SHUTDOWN_TIMEOUT or are named in the error and may outlive RunWith.
// Workers that must stop before the HTTP drain should instead run beside
// [Server.Run] with the same context.
func (s *Server) RunWith(ctx context.Context, workers ...Worker) error {
	// serving ends when ctx does, or when a worker fails.
	serving, stopServing := context.WithCancel(ctx)
	defer stopServing()

	// working outlives ctx: it ends when the server has stopped.
	working, stopWorking := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWorking()

	var (
		mu      sync.Mutex // guards first and running: a worker abandoned below may still report
		first   error
		running = make(map[string]int, len(workers)) // by name: two workers may share one
		stopped = make(chan struct{})
		wg      sync.WaitGroup
	)

	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()

		if err != nil && first == nil {
			first = err

			stopServing()
		}
	}

	for _, worker := range workers {
		running[worker.Name]++

		wg.Go(func() {
			err := s.Guard(worker.Name, working, worker.Run)()

			mu.Lock()
			if running[worker.Name]--; running[worker.Name] == 0 {
				delete(running, worker.Name)
			}
			mu.Unlock()

			if errors.Is(err, context.Canceled) && working.Err() != nil {
				return
			}

			fail(err)
		})
	}

	go func() {
		wg.Wait()
		close(stopped)
	}()

	fail(s.Run(serving))
	stopWorking()

	budget := time.NewTimer(s.cfg.ShutdownTimeout)
	defer budget.Stop()

	select {
	case <-stopped:
	case <-budget.C:
		mu.Lock()
		defer mu.Unlock()

		return errors.Join(first, fmt.Errorf("httpx: workers %q still running %s after they were told to stop",
			slices.Sorted(maps.Keys(running)), s.cfg.ShutdownTimeout))
	}

	mu.Lock()
	defer mu.Unlock()

	return first
}

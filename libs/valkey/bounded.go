package valkey

import (
	"context"
	"errors"

	valkeygo "github.com/valkey-io/valkey-go"
)

// blockingPipeline is the pipeline length from which the library moves a
// DoMulti to a dedicated connection (its DefaultBlockingPipeline, set
// explicitly so the guard below and the library agree on it).
const blockingPipeline = valkeygo.DefaultBlockingPipeline

// UPSTREAM-WORKAROUND(valkey-go ≤ 1.0.79): docs/UPSTREAM-WORKAROUNDS.md.
//
// valkey-go miscounts dedicated connections when a waiter's context ends,
// permanently weakening its pool limit. bounded uses a semaphore to prevent
// library queueing and enforce Config.PoolSize. Pipelined commands bypass it.
// TestUpstreamPoolLimitLeaksOnACancelledWaiter detects when this can be removed.
//
// Streaming calls are rejected because their separate pool and caller-held
// connections cannot be bounded here.
type bounded struct {
	valkeygo.Client

	slots chan struct{}
}

// ErrStreamUnsupported is the error of every stream returned by DoStream /
// DoMultiStream of [Cache.Client]: a streaming call would hold a connection
// outside the PoolSize bound. Read the value with an ordinary command, or
// build a separate valkey-go client for streaming.
var ErrStreamUnsupported = errors.New("valkey: DoStream / DoMultiStream are not available through this client (they would escape pool_size)")

func newBounded(client valkeygo.Client, size int) *bounded {
	return &bounded{Client: client, slots: make(chan struct{}, size)}
}

// acquire takes a slot, or returns ctx's error without taking one.
func (b *bounded) acquire(ctx context.Context) error {
	// An ended context loses even when a slot is free: select picks at
	// random among ready cases, and the library must never see this call.
	if err := ctx.Err(); err != nil {
		return err
	}

	select {
	case b.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *bounded) release() { <-b.slots }

func (b *bounded) Do(ctx context.Context, cmd valkeygo.Completed) valkeygo.ValkeyResult {
	if !cmd.IsBlock() {
		return b.Client.Do(ctx, cmd)
	}

	if err := b.acquire(ctx); err != nil {
		return valkeygo.NewErrorResult(err)
	}
	defer b.release()

	return b.Client.Do(ctx, cmd)
}

func (b *bounded) DoMulti(ctx context.Context, multi ...valkeygo.Completed) []valkeygo.ValkeyResult {
	if !dedicated(multi) {
		return b.Client.DoMulti(ctx, multi...)
	}

	if err := b.acquire(ctx); err != nil {
		out := make([]valkeygo.ValkeyResult, len(multi))
		for i := range out {
			out[i] = valkeygo.NewErrorResult(err)
		}

		return out
	}
	defer b.release()

	return b.Client.DoMulti(ctx, multi...)
}

// dedicated reports whether the library will run this pipeline on a
// dedicated connection: one of its commands blocks, or it is long.
func dedicated(multi []valkeygo.Completed) bool {
	if len(multi) >= blockingPipeline {
		return true
	}

	for i := range multi {
		if multi[i].IsBlock() {
			return true
		}
	}

	return false
}

// Dedicated and Dedicate have no context in the library's API: like there,
// the caller waits for a connection as long as it takes.
func (b *bounded) Dedicated(fn func(valkeygo.DedicatedClient) error) error {
	b.slots <- struct{}{}
	defer b.release()

	return b.Client.Dedicated(fn)
}

func (b *bounded) Dedicate() (valkeygo.DedicatedClient, func()) {
	b.slots <- struct{}{}

	client, cancel := b.Client.Dedicate()

	return client, func() {
		cancel()
		b.release()
	}
}

// DoStream is refused: see [ErrStreamUnsupported].
func (b *bounded) DoStream(context.Context, valkeygo.Completed) valkeygo.ValkeyResultStream {
	return valkeygo.NewErrorResultStream(ErrStreamUnsupported)
}

// DoMultiStream is refused: see [ErrStreamUnsupported].
func (b *bounded) DoMultiStream(context.Context, ...valkeygo.Completed) valkeygo.MultiValkeyResultStream {
	return valkeygo.NewErrorResultStream(ErrStreamUnsupported)
}

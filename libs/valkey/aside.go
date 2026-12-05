package valkey

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/wundernightmare/golang-basics/libs/resilience"
)

// tombstoneValue marks a key as "recently invalidated". [Cache.Get] reports it
// as a miss, and [Cache.SetNX] (so [Aside]) cannot overwrite it; it is not
// valid JSON, so no cached value can collide with it.
const tombstoneValue = "\x00valkey:tombstone"

// Tombstone invalidates key after a source write commits. Until ttl expires,
// reads miss and fills cannot overwrite the marker, preventing an earlier load
// from restoring stale data. Choose ttl above the slowest load-to-fill interval.
func (c *Cache) Tombstone(ctx context.Context, key string, ttl time.Duration) error {
	if ttl <= 0 {
		return fmt.Errorf("valkey: tombstone %q: ttl must be positive", key)
	}

	if err := c.Set(ctx, key, tombstoneValue, ttl); err != nil {
		return fmt.Errorf("valkey: tombstone: %w", err)
	}

	return nil
}

// ErrLoadPanic is the error of an [Aside] call whose loader panicked.
var ErrLoadPanic = errors.New("valkey: loader panicked")

// Aside returns the JSON value at key, or calls load and fills the cache. The
// boolean reports a cache hit.
//
// Concurrent misses share a load while retaining their own wait contexts. The
// shared load keeps its starter's deadline but ignores its cancellation; a
// waiter with time remaining retries after that deadline. Shared reference
// values must be treated as read-only, and a key must always use the same T.
//
// Fills use SET NX with ttl ±10% and never overwrite tombstones. Corrupt values
// are compare-and-set with loaded data. Cache failures fall back to load and
// are logged at a limited rate; failed lookups skip the fill. Loader errors are
// returned unchanged and panics wrap [ErrLoadPanic].
//
// Keys appear in logs and errors and must not contain secrets or personal data.
func Aside[T any](ctx context.Context, cache *Cache, key string, ttl time.Duration, load func(ctx context.Context) (T, error)) (T, bool, error) {
	var zero T

	v, hit, fill, err := lookup[T](ctx, cache, key)
	if hit || err != nil {
		return v, hit, err
	}

	for {
		// Written by the load's goroutine before it sends the result, read
		// here only after receiving it.
		led := false

		result := cache.flight.DoChan(key, func() (any, error) {
			led = true

			return loadAndFill(ctx, cache, key, ttl, load, fill)
		})
		select {
		case res := <-result:
			// The load this caller joined ran out of its starter's time,
			// not of this caller's.
			if !led && errors.Is(res.Err, context.DeadlineExceeded) && ctx.Err() == nil {
				continue
			}

			if res.Err != nil {
				return zero, false, res.Err
			}

			v, ok := res.Val.(T)
			if !ok {
				return zero, false, fmt.Errorf("valkey: aside %q: a concurrent load of this key returned %T, not %T", key, res.Val, zero)
			}

			return v, false, nil
		case <-ctx.Done():
			return zero, false, ctx.Err()
		}
	}
}

// fillFunc writes a loaded value to the cache; nil means "do not".
type fillFunc func(ctx context.Context, key, value string, ttl time.Duration)

// lookup is the read half of [Aside]: the hit, or how a load is to fill the
// cache afterwards.
func lookup[T any](ctx context.Context, cache *Cache, key string) (v T, hit bool, fill fillFunc, err error) {
	raw, found, err := cache.Get(ctx, key)

	switch {
	case err != nil && ctx.Err() != nil:
		return v, false, nil, ctx.Err()
	case err != nil:
		cache.lookupWarn.log(ctx, cache.log, "valkey: lookup failed, loading from source", "key", key, "err", err)

		return v, false, nil, nil
	case !found:
		return v, false, cache.fillNew, nil
	}

	if json.Unmarshal([]byte(raw), &v) == nil {
		return v, true, nil, nil
	}

	cache.log.WarnContext(ctx, "valkey: discarding corrupt cache entry", "key", key)

	var zero T

	return zero, false, func(ctx context.Context, key, value string, ttl time.Duration) {
		cache.fillOver(ctx, key, raw, value, ttl)
	}, nil
}

// loadAndFill is the shared half of [Aside], run once per flight: detached
// from the starter's cancellation, under the starter's deadline.
func loadAndFill[T any](ctx context.Context, cache *Cache, key string, ttl time.Duration, load func(ctx context.Context) (T, error), fill fillFunc) (T, error) {
	lctx := context.WithoutCancel(ctx)
	if dl, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc

		lctx, cancel = context.WithDeadline(lctx, dl)
		defer cancel()
	}

	v, err := guarded(lctx, cache, key, load)
	if err != nil || fill == nil {
		return v, err
	}

	if b, err := json.Marshal(v); err != nil {
		cache.log.WarnContext(lctx, "valkey: cannot encode value for the cache", "key", key, "err", err)
	} else {
		fill(lctx, key, string(b), resilience.Jitter(ttl))
	}

	return v, nil
}

// guarded runs load and turns its panic into an error.
func guarded[T any](ctx context.Context, cache *Cache, key string, load func(ctx context.Context) (T, error)) (v T, err error) {
	defer func() {
		if r := recover(); r != nil {
			cache.log.ErrorContext(ctx, "valkey: loader panicked", "key", key, "panic", r, "stack", string(debug.Stack()))

			err = fmt.Errorf("valkey: aside %q: %w: %v", key, ErrLoadPanic, r)
		}
	}()

	return load(ctx)
}

// fillNew is the fill after a miss.
func (c *Cache) fillNew(ctx context.Context, key, value string, ttl time.Duration) {
	if _, err := c.SetNX(ctx, key, value, ttl); err != nil {
		c.fillWarn.log(ctx, c.log, "valkey: cache write failed", "key", key, "err", err)
	}
}

// fillOver is the fill over an entry that did not decode: it replaces
// exactly the bytes that were read.
func (c *Cache) fillOver(ctx context.Context, key, corrupt, value string, ttl time.Duration) {
	if _, err := c.Replace(ctx, key, corrupt, value, ttl); err != nil {
		c.fillWarn.log(ctx, c.log, "valkey: cache write failed", "key", key, "err", err)
	}
}

// Package valkey wraps valkey-go with configuration, health checks, metrics,
// tracing, and cache-aside helpers. [Aside] coalesces loads and jitters TTLs;
// [Cache.Tombstone] provides delete-safe invalidation.
//
// # Invalidation
//
// Fills use SET NX, or compare-and-set for an undecodable entry. After a write
// commits, [Cache.Tombstone] replaces the key with a short-lived tombstone so
// an earlier load cannot fill it with stale data. Reads bypass the tombstone;
// the first read after its expiry refills the key.
//
// Set the tombstone TTL above the slowest load-to-fill interval. If its write
// fails, the previous entry's TTL bounds staleness.
//
// A service typically does:
//
//	c, err := valkey.New(cfg.Valkey, logger)
//	if err != nil { … }
//	defer c.Close()
//	srv.Health.Register("valkey", c.ReadyCheck(), httpx.Optional())
//	srv.Metrics.Registry.MustRegister(c.Collectors()...)
//
//	task, hit, err := valkey.Aside(ctx, c, "task:"+id, time.Minute,
//		func(ctx context.Context) (Task, error) { return store.Get(ctx, id) })
//
//	// after the UPDATE / DELETE has committed:
//	_ = c.Tombstone(ctx, "task:"+id, 5*time.Second)
package valkey

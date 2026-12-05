// Package tiercache provides a fixed-size in-process L1 and shared Valkey L2
// in front of a [Loader]. Both levels store the same envelope and payload.
//
// # Reading
//
//	age < SoftTTL            serve L1
//	SoftTTL ≤ age < HardTTL  serve L1 and refresh in the background
//	HardTTL ≤ age            read L2, then the source
//	loader failure           serve stale for StaleIfError, if configured
//
// Expired entries are ignored. SoftTTL == HardTTL disables stale reads.
// Concurrent callers share one lookup per key. If the caller that started it
// cancels, remaining callers may start another. Loader, codec, and remote
// panics become [ErrPanic].
//
// # Running without L2
//
// A nil, slow, or unreachable [Remote] falls back to the loader. L2 calls have
// deadlines and may be skipped by [Config.Breaker]. Without L2, cross-process
// sharing and invalidation are unavailable; existing L1 entries remain bounded
// by their TTL.
//
// # Invalidation
//
// Call [Cache.Invalidate] after a write commits. It clears local L1, writes an
// L2 tombstone to reject stale fills, and publishes invalidation to other
// processes. Reconnecting the at-most-once subscription clears L1. After
// Invalidate returns, local reads cannot join an older lookup, even if publish
// fails or subscriptions are disabled. Without Invalidate, staleness is bounded
// by HardTTL.
//
// # Keys and memory
//
// Keys contain 1 to [MaxKeyLen] bytes and pass unchanged to the loader, L2, and
// invalidation channel. Use [KeyOf] for secrets.
//
// [New] builds a fixed-capacity [Store] from [Config.MaxBytes]. Package offheap
// uses 32 MiB increments outside the Go heap, never returns memory to the OS,
// and rejects entries of 64 KiB or more. Package onheap uses at least 512 KiB
// on the Go heap and accepts entries up to 1/1024 of capacity. Both keep a
// 16-byte on-heap index per entry. Oversized entries bypass L1. Prefix keys to
// share one cache budget. Package storetest verifies custom Store implementations.
//
// Example:
//
//	creds, err := tiercache.New(cfg.Credentials, offheap.New, credential.Codec{}, store.Credential, remote, logger)
//	if err != nil { … }
//	defer creds.Close()
//	srv.Metrics.Registry.MustRegister(creds.Collectors()...)
//	c, err := creds.Get(ctx, tiercache.KeyOf(apiKey))
//	if err := creds.Invalidate(ctx, tiercache.KeyOf(apiKey)); err != nil { log.WarnContext(ctx, …) }
package tiercache

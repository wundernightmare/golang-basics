// Package s3 wraps AWS SDK for Go v2 with configuration, deadlines, health
// checks, metrics, tracing, bounded reads, and multipart uploads. S3_ENDPOINT
// supports compatible stores.
//
// A service typically does:
//
//	store, err := s3.New(ctx, cfg.S3, logger)
//	if err != nil { … }
//	defer store.Close()
//	srv.Health.Register("s3", store.ReadyCheck(), httpx.Optional())
//	srv.Metrics.Registry.MustRegister(store.Collectors()...)
//
//	err = store.Put(ctx, key, body, "application/zstd")
//
// [New] does no network I/O, so a store that is down does not stop a service
// that can work without it from starting; [Client.Ensure] verifies the bucket
// when the service wants to know at boot.
package s3

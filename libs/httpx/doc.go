// Package httpx provides HTTP services built on net/http and ServeMux:
// middleware, a separate admin listener, health checks, metrics, tracing,
// structured logging, RFC 9457 errors, runtime controls, and graceful shutdown.
// Configuration comes from environment or YAML. See [Server], [Config], and
// [Metrics] for extension points.
//
// A service typically does:
//
//	cfg, err := httpx.LoadConfig("PING_")
//	cfg.Service = "ping"
//	log := httpx.NewLogger(cfg.LogConfig())
//	srv, err := httpx.NewServer(cfg, log)
//	srv.Mux().HandleFunc("GET /ping", func(w http.ResponseWriter, r *http.Request) {
//		httpx.WriteJSON(w, http.StatusOK, map[string]string{"message": "pong"})
//	})
//	ctx, stop := httpx.SignalContext()
//	defer stop()
//	err = srv.Run(ctx)
//
// Log with the context in hand (log.InfoContext(ctx, …)) so the line carries
// the trace it belongs to. Metrics are Prometheus-native (pull); traces are
// the only signal pushed through OpenTelemetry — see libs/otelx.
package httpx

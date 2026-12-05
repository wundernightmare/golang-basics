// Package grpcx configures outbound gRPC connections with per-target
// resilience policies.
//
//	cfg, err := grpcx.ParseYAML(yamlBytes)
//	c, err := grpcx.New(cfg, grpcx.WithLogger(log), grpcx.WithRegisterer(reg))
//	defer c.Close()
//
//	conn, err := c.Conn("billing")
//	invoices := billingv1.NewInvoicesClient(conn)
//	resp, err := invoices.Get(ctx, req)
//	if errors.Is(err, grpcx.ErrCircuitOpen) { /* the dependency is down; fail fast */ }
//
// The service config controls grpc-go retries, throttling, load balancing,
// keepalive, and TLS. This package adds circuit breaking, default deadlines,
// Prometheus metrics, and otelgrpc tracing.
//
// # Failures
//
// The breaker counts Unavailable, DeadlineExceeded, Internal, Unknown, and
// DataLoss, including caller deadlines. Other statuses, cancellation, and
// [LocalRejection] do not count. Calls are observed after gRPC retries; streams
// are observed when they end.
package grpcx

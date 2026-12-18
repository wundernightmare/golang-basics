package integration_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/wundernightmare/golang-basics/libs/testx/containers"
)

// tracing is where the suite reaches the local OTLP/query server, as host:port.
type tracing struct {
	Plain, TLS, MTLS, TLS13, Expired, Counted, Query string
}

var (
	otlpPlain, otlpTLS, otlpMTLS, otlpTLS13, otlpExpired, otlpCounted, queryGRPC string
	backend                                                                      *traceBackend
)

type traceBackend struct {
	mu        sync.RWMutex
	batches   map[string][]*tracepb.ResourceSpans
	accepted  atomic.Int64
	servers   []*grpc.Server
	listeners []net.Listener
	endpoints tracing
}

type traceService struct {
	coltracepb.UnimplementedTraceServiceServer
	backend *traceBackend
	counted bool
}

func (s *traceService) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	s.backend.store(req, s.counted)
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

func (b *traceBackend) store(req *coltracepb.ExportTraceServiceRequest, counted bool) {
	if len(req.GetResourceSpans()) == 0 {
		return
	}

	if counted {
		b.accepted.Add(int64(spanCount(req.GetResourceSpans())))
	}

	service := serviceName(req.GetResourceSpans())

	b.mu.Lock()
	defer b.mu.Unlock()

	for _, existing := range b.batches[service] {
		if proto.Equal(existing, req.GetResourceSpans()[0]) {
			return
		}
	}

	b.batches[service] = append(b.batches[service], req.GetResourceSpans()[0])
}

func serviceName(spans []*tracepb.ResourceSpans) string {
	for _, rs := range spans {
		for _, attr := range rs.GetResource().GetAttributes() {
			if attr.GetKey() == "service.name" {
				return attr.GetValue().GetStringValue()
			}
		}
	}

	return ""
}

func spanCount(spans []*tracepb.ResourceSpans) int {
	total := 0

	for _, rs := range spans {
		for _, scope := range rs.GetScopeSpans() {
			total += len(scope.GetSpans())
		}
	}

	return total
}

func (b *traceBackend) stream(service string, stream grpc.ServerStream) error {
	b.mu.RLock()
	batches := append([]*tracepb.ResourceSpans(nil), b.batches[service]...)
	b.mu.RUnlock()

	for _, rs := range batches {
		frame, err := proto.Marshal(&tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{rs}})
		if err != nil {
			return err
		}

		if err := stream.SendMsg(&frame); err != nil {
			return err
		}
	}

	return nil
}

type queryAPI interface {
	FindTraces(request []byte, stream grpc.ServerStream) error
}

type queryService struct{ backend *traceBackend }

func (q *queryService) FindTraces(request []byte, stream grpc.ServerStream) error {
	return q.backend.stream(queryServiceName(request), stream)
}

func queryServiceName(request []byte) string {
	query := consumeField(request, 1)
	return string(consumeField(query, 1))
}

func consumeField(data []byte, want int) []byte {
	for len(data) > 0 {
		field, wire, n := consumeTag(data)
		if n < 0 {
			return nil
		}

		data = data[n:]

		value, n := consumeWire(data, wire)
		if n < 0 {
			return nil
		}

		if field == want {
			return value
		}

		data = data[n:]
	}

	return nil
}

func consumeTag(data []byte) (int, int, int) {
	if len(data) == 0 {
		return 0, 0, -1
	}

	value, n := consumeVarint(data)

	return int(value >> 3), int(value & 7), n
}

func consumeVarint(data []byte) (uint64, int) {
	var value uint64

	for i, b := range data {
		if i == 10 {
			return 0, -1
		}

		value |= uint64(b&0x7f) << (7 * i)
		if b < 0x80 {
			return value, i + 1
		}
	}

	return 0, -1
}

func consumeWire(data []byte, wire int) ([]byte, int) {
	switch wire {
	case 0:
		_, n := consumeVarint(data)
		return nil, n
	case 1:
		if len(data) < 8 {
			return nil, -1
		}

		return data[:8], 8
	case 2:
		length, n := consumeVarint(data)
		if n < 0 || length > uint64(len(data)-n) {
			return nil, -1
		}

		return data[n : n+int(length)], n + int(length)
	case 5:
		if len(data) < 4 {
			return nil, -1
		}

		return data[:4], 4
	default:
		return nil, -1
	}
}

func startTraceBackend(pki *containers.PKI) error {
	serverCert, err := tls.X509KeyPair(pki.ServerCert, pki.ServerKey)
	if err != nil {
		return err
	}

	expiredCert, err := tls.X509KeyPair(pki.ExpiredCert, pki.ExpiredKey)
	if err != nil {
		return err
	}

	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(pki.CA)

	backend = &traceBackend{batches: make(map[string][]*tracepb.ResourceSpans)}
	listeners := []struct {
		name    string
		config  *tls.Config
		counted bool
		query   bool
	}{
		{name: "plain"},
		{name: "tls", config: &tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS12, NextProtos: []string{"h2"}}},
		{name: "mtls", config: &tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS12, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert, NextProtos: []string{"h2"}}},
		{name: "tls13", config: &tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"}}},
		{name: "expired", config: &tls.Config{Certificates: []tls.Certificate{expiredCert}, MinVersion: tls.VersionTLS12, NextProtos: []string{"h2"}}},
		{name: "counted", counted: true},
		{name: "query", query: true},
	}

	for _, item := range listeners {
		if err := backend.listen(item.name, item.config, item.counted, item.query); err != nil {
			backend.close()
			return err
		}
	}

	otlpPlain = backend.endpoints.Plain
	otlpTLS = backend.endpoints.TLS
	otlpMTLS = backend.endpoints.MTLS
	otlpTLS13 = backend.endpoints.TLS13
	otlpExpired = backend.endpoints.Expired
	otlpCounted = backend.endpoints.Counted
	queryGRPC = backend.endpoints.Query

	return nil
}

func (b *traceBackend) listen(name string, config *tls.Config, counted, query bool) error {
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		return fmt.Errorf("listen %s: %w", name, err)
	}

	if config != nil {
		listener = tls.NewListener(listener, config)
	}

	var server *grpc.Server
	if query {
		server = grpc.NewServer(grpc.ForceServerCodecV2(rawCodec{}))
		server.RegisterService(&grpc.ServiceDesc{
			ServiceName: "integration.test.TraceQuery",
			HandlerType: (*queryAPI)(nil),
			Streams: []grpc.StreamDesc{{
				StreamName:    "FindTraces",
				ServerStreams: true,
				Handler: func(srv any, stream grpc.ServerStream) error {
					var request []byte
					if err := stream.RecvMsg(&request); err != nil {
						return err
					}

					return srv.(queryAPI).FindTraces(request, stream)
				},
			}},
		}, &queryService{backend: b})
	} else {
		server = grpc.NewServer()
		coltracepb.RegisterTraceServiceServer(server, &traceService{backend: b, counted: counted})
	}

	b.servers = append(b.servers, server)

	b.listeners = append(b.listeners, listener)
	go func() { _ = server.Serve(listener) }()

	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		return err
	}

	b.setEndpoint(name, "localhost:"+port)

	return nil
}

func (b *traceBackend) setEndpoint(name, addr string) {
	switch name {
	case "plain":
		b.endpoints.Plain = addr
	case "tls":
		b.endpoints.TLS = addr
	case "mtls":
		b.endpoints.MTLS = addr
	case "tls13":
		b.endpoints.TLS13 = addr
	case "expired":
		b.endpoints.Expired = addr
	case "counted":
		b.endpoints.Counted = addr
	case "query":
		b.endpoints.Query = addr
	}
}

func (b *traceBackend) close() {
	for _, server := range b.servers {
		server.Stop()
	}

	for _, listener := range b.listeners {
		_ = listener.Close()
	}
}

func traceServer(tb testing.TB) tracing {
	tb.Helper()

	if backend == nil {
		tb.Fatal("the local trace server was not started")
	}

	return backend.endpoints
}

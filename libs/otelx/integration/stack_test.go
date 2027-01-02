package integration_test

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/wundernightmare/golang-basics/libs/testx/containers"
)

// collectorConfig is the file under test: the configuration the repository
// ships for the observability stack, not a copy of it.
const collectorConfig = "../../../docker/observability/otel-collector.yml"

// composeFile is the stack that runs collectorConfig; the suite reads the
// collector image out of it, so the version tested is the version shipped.
const composeFile = "../../../docker/observability.yml"

const (
	collectorImage      = "otel/opentelemetry-collector-contrib:0.162.0"
	victoriaTracesImage = "victoriametrics/victoria-traces:v0.13.0"
)

// Ports inside the containers.
const (
	collectorOTLP       = "4318/tcp" // OTLP/HTTP — what otelx exports to
	collectorHealth     = "13133/tcp"
	victoriaTracesOTLP  = "4317/tcp" // OTLP/gRPC — what the collector exports to
	victoriaTracesQuery = "10428/tcp"
)

// decisionWait is OTEL_TAIL_DECISION_WAIT for the suite: the shipped default
// (10s) is sized for real traces, the suite's traces arrive in one batch.
const decisionWait = "1s"

// store is where the suite reaches VictoriaTraces: the base of its
// Jaeger-compatible query API, and the host port of its OTLP/gRPC listener.
type store struct {
	QueryURL string
	OTLPPort string
}

func victoriaTraces(tb testing.TB) store {
	tb.Helper()

	return containers.Fixture(tb, "victoria-traces", func(ctx context.Context) (store, testcontainers.Container, error) {
		ctr, err := testcontainers.Run(ctx, victoriaTracesImage,
			testcontainers.WithExposedPorts(victoriaTracesOTLP, victoriaTracesQuery),
			testcontainers.WithCmd(
				"-storageDataPath=/tmp/victoria-traces-data",
				"-otlpGRPCListenAddr=:4317",
				"-insert.indexFlushInterval=1s",
				"-search.latencyOffset=1s",
			),
			testcontainers.WithWaitStrategy(wait.ForAll(
				wait.ForHTTP("/").WithPort(victoriaTracesQuery).WithStatusCodeMatcher(func(code int) bool { return code == 200 }),
				wait.ForListeningPort(victoriaTracesOTLP),
			).WithStartupTimeoutDefault(90*time.Second)))
		if err != nil {
			return store{}, ctr, err
		}

		return store{
			QueryURL: "http://localhost:" + containers.HostPort(tb, ctr, victoriaTracesQuery) + "/select/jaeger",
			OTLPPort: containers.HostPort(tb, ctr, victoriaTracesOTLP),
		}, ctr, nil
	})
}

// rejected remembers, per collector fixture, that the collector refused the
// shipped configuration, so that every test asking for that collector fails
// — not only the first one.
var rejected sync.Map // fixture name → string

// collector starts an OpenTelemetry Collector with the shipped configuration
// and returns the "host:port" of its OTLP/HTTP receiver. baselinePercent is
// OTEL_TAIL_SAMPLING_PERCENTAGE: the share of otherwise uninteresting traces
// the collector keeps. Each share is a collector of its own, started once.
//
// The collector exports to the suite's VictoriaTraces through the host
// (host.docker.internal), so no container network is needed.
//
// A collector that exits instead of becoming healthy has refused the
// configuration. That is a failure of the file under test, never a reason to
// skip: the test fails with the collector's own log.
func collector(tb testing.TB, baselinePercent string) string {
	tb.Helper()

	backend := victoriaTraces(tb)
	name := "collector-baseline-" + baselinePercent

	endpoint := containers.Fixture(tb, name, func(ctx context.Context) (string, testcontainers.Container, error) {
		ctr, err := testcontainers.Run(ctx, collectorImage,
			testcontainers.WithExposedPorts(collectorOTLP, collectorHealth),
			testcontainers.WithCmd("--config=/etc/otelcol-contrib/config.yaml"),
			testcontainers.WithFiles(testcontainers.ContainerFile{
				HostFilePath: collectorConfig, ContainerFilePath: "/etc/otelcol-contrib/config.yaml", FileMode: 0o644,
			}),
			testcontainers.WithEnv(map[string]string{
				"OTEL_TAIL_DECISION_WAIT":        decisionWait,
				"OTEL_TAIL_SAMPLING_PERCENTAGE":  baselinePercent,
				"OTEL_COLLECTOR_TRACES_ENDPOINT": "host.docker.internal:" + backend.OTLPPort,
			}),
			testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
				hc.ExtraHosts = append(hc.ExtraHosts, "host.docker.internal:host-gateway")
			}),
			testcontainers.WithWaitStrategy(wait.ForAll(
				wait.ForHTTP("/").WithPort(collectorHealth).WithStatusCodeMatcher(func(code int) bool { return code == 200 }),
				wait.ForListeningPort(collectorOTLP).SkipInternalCheck(),
			).WithStartupTimeoutDefault(60*time.Second)))
		if err != nil {
			if reason, exited := exitReason(ctx, ctr); exited {
				_ = testcontainers.TerminateContainer(ctr)

				rejected.Store(name, reason)
				tb.Fatalf("the collector did not accept %s:\n%s", collectorConfig, reason)
			}

			return "", ctr, err
		}

		return "localhost:" + containers.HostPort(tb, ctr, collectorOTLP), ctr, nil
	})

	if reason, ok := rejected.Load(name); ok {
		tb.Fatalf("the collector did not accept %s:\n%s", collectorConfig, reason)
	}

	return endpoint
}

// exitReason reports whether a container that failed to start was created
// and has exited by itself — the collector's answer to a configuration it
// cannot load — and returns its exit code and log. A container that was never
// created, or is still running, is the container runtime's problem instead.
func exitReason(ctx context.Context, ctr testcontainers.Container) (string, bool) {
	if ctr == nil {
		return "", false
	}

	state, err := ctr.State(ctx)
	if err != nil || state == nil || state.Running {
		return "", false
	}

	var log []byte

	if logs, err := ctr.Logs(ctx); err == nil {
		log, _ = io.ReadAll(logs)
		_ = logs.Close()
	}

	return fmt.Sprintf("exit code %d\n%s", state.ExitCode, log), true
}

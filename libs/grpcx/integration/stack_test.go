package integration_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/wundernightmare/golang-basics/libs/testx/containers"
)

// caddyImage is an HTTP server that is not a gRPC server: what a call meets
// when a gateway, a load balancer or a misrouted address answers instead of
// the service.
const caddyImage = "caddy:2.10.2"

const (
	gatewayPlain = "8080/tcp" // h2c
	gatewayTLS   = "8443/tcp" // HTTP/2 over TLS
)

// gatewayConfig answers every method of a "service" named after an HTTP
// outcome with that outcome: /http503.Gateway/Call gets a 503, and so on.
const gatewayConfig = `{
	admin off
	auto_https off
	default_sni localhost
	servers :8080 {
		protocols h1 h2c
	}
}

(outcomes) {
	handle /http401.Gateway/* {
		respond "who are you" 401
	}
	handle /http403.Gateway/* {
		respond "not you" 403
	}
	handle /http404.Gateway/* {
		respond "no such route" 404
	}
	handle /http429.Gateway/* {
		respond "slow down" 429
	}
	handle /http502.Gateway/* {
		respond "bad gateway" 502
	}
	handle /http503.Gateway/* {
		respond "no healthy upstream" 503
	}
	handle /http504.Gateway/* {
		respond "upstream timed out" 504
	}
	handle /html200.Gateway/* {
		header Content-Type text/html
		respond "<html>maintenance</html>" 200
	}
	handle {
		respond "unrouted" 404
	}
}

:8080 {
	import outcomes
}

:8443 {
	tls /certs/server.crt /certs/server.key
	import outcomes
}
`

// gateway is where the suite reaches Caddy, as "host:port".
type gateway struct{ Plain, TLS string }

func httpGateway(tb testing.TB) gateway {
	tb.Helper()

	return containers.Fixture(tb, "gateway", func(ctx context.Context) (gateway, testcontainers.Container, error) {
		file := func(path string, content []byte) testcontainers.ContainerFile {
			return testcontainers.ContainerFile{Reader: bytes.NewReader(content), ContainerFilePath: path, FileMode: 0o644}
		}

		ctr, err := testcontainers.Run(ctx, caddyImage,
			testcontainers.WithExposedPorts(gatewayPlain, gatewayTLS),
			testcontainers.WithFiles(
				file("/etc/caddy/Caddyfile", []byte(gatewayConfig)),
				file("/certs/server.crt", certs.ServerCert),
				file("/certs/server.key", certs.ServerKey),
			),
			testcontainers.WithWaitStrategy(wait.ForListeningPort(gatewayPlain).WithStartupTimeout(60*time.Second)))
		if err != nil {
			return gateway{}, ctr, err
		}

		return gateway{
			Plain: "localhost:" + containers.HostPort(tb, ctr, gatewayPlain),
			TLS:   "localhost:" + containers.HostPort(tb, ctr, gatewayTLS),
		}, ctr, nil
	})
}

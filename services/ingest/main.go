// Command ingest acknowledges events only after Kafka or the S3 archive makes
// them durable. INGEST_MODE selects HTTP ingestion or single-instance compaction.
package main

import (
	"os"

	"github.com/wundernightmare/golang-basics/libs/httpx"
	"github.com/wundernightmare/golang-basics/services/ingest/internal/app"
	"github.com/wundernightmare/golang-basics/services/ingest/internal/config"
	_ "github.com/wundernightmare/golang-basics/services/ingest/internal/kafkaprovider" // the Kafka client, picked at build time
)

func main() {
	boot := httpx.Boot[config.Config]{
		Name: "ingest", Prefix: config.EnvPrefix, File: "INGEST_CONFIG",
		Load:     func() (config.Config, error) { return config.Load(os.Getenv("INGEST_CONFIG")) },
		Defaults: config.Defaults,
	}

	cfg, code, ok := boot.Config(os.Args[1:], os.Stdout, os.Stderr)
	if !ok {
		os.Exit(code)
	}

	if err := run(cfg); err != nil {
		os.Exit(1)
	}
}

func run(cfg config.Config) error {
	ctx, stop := httpx.SignalContext()
	defer stop()

	return app.Run(ctx, cfg, httpx.NewLogger(cfg.LogConfig()), nil)
}

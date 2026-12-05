// Package config loads the consumer worker's settings: an optional YAML file
// (CONSUMER_CONFIG) overlaid with CONSUMER_-prefixed environment variables,
// through httpx.LoadYAML. The service config embeds the libs' own Config
// structs, so every tuning knob a lib grows is configurable here without
// copying fields.
package config

import (
	"errors"
	"fmt"

	"github.com/wundernightmare/golang-basics/libs/httpx"
	"github.com/wundernightmare/golang-basics/libs/kafka"
	"github.com/wundernightmare/golang-basics/libs/otelx"
)

// Prefix is the environment-variable prefix of every key.
const Prefix = "CONSUMER_"

// Config combines httpx, kafka, and otelx settings with CONSUMER_ prefixes.
// KAFKA_BROKERS is required. HTTP_ADDR is ignored; the admin listener defaults
// to ":9083". DEDUPE_SIZE bounds remembered event IDs (default 10000).
type Config struct {
	httpx.Config `yaml:",inline"`
	Kafka        kafka.Config `yaml:"kafka"`
	OTel         otelx.Config `yaml:"otel"`
	DedupeSize   int          `env:"DEDUPE_SIZE" envDefault:"10000" yaml:"dedupe_size"`
}

// Load reads the YAML file at path (optional: a missing file means env-only),
// overlays the CONSUMER_ environment and validates the result. Service-level
// defaults (name, admin port, client id) are set before loading, so the file
// and the environment still override them.
func Load(path string) (Config, error) { return LoadFrom(path, nil) }

// LoadFrom is [Load] with an explicit environment; nil uses the process environment.
func LoadFrom(path string, environ map[string]string) (Config, error) {
	cfg := preset()
	if err := httpx.LoadYAMLFrom(path, Prefix, environ, &cfg); err != nil {
		return Config{}, err
	}

	cfg.Addr = "" // a worker serves no API: admin listener only
	if cfg.OTel.Version == "" {
		cfg.OTel.Version = httpx.Version
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func preset() Config {
	var cfg Config

	cfg.Service = "consumer"
	cfg.AdminAddr = ":9083"
	cfg.Kafka.ClientID = "consumer"
	cfg.OTel.ServiceName = "consumer"

	return cfg
}

// Defaults is the configuration with nothing set: what --config-reference
// prints.
func Defaults() (Config, error) {
	cfg := preset()
	if err := httpx.Defaults(Prefix, &cfg); err != nil {
		return Config{}, err
	}

	cfg.Addr = "" // as Load: no API listener

	return cfg, nil
}

// Validate checks every part and reports all problems at once.
func (c *Config) Validate() error {
	var errs []error
	if err := c.Config.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("http: %w", err))
	}

	if err := c.Kafka.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("kafka: %w", err))
	}

	if err := c.OTel.Validate(); err != nil {
		errs = append(errs, err)
	}

	if c.DedupeSize <= 0 {
		errs = append(errs, errors.New("DEDUPE_SIZE must be positive"))
	}

	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("consumer config: %w", err)
	}

	return nil
}

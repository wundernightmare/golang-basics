package valkey

import (
	"crypto/tls"
	"errors"
	"fmt"
	"math/bits"
	"net/url"
	"time"

	"github.com/caarlos0/env/v11"
	valkeygo "github.com/valkey-io/valkey-go"

	"github.com/wundernightmare/golang-basics/libs/secret"
)

// CompareAndSetMode selects the server-side implementation of [Cache.Replace].
type CompareAndSetMode string

const (
	// CompareAndSetIFEQ uses SET IFEQ, available since Valkey 8.1.
	CompareAndSetIFEQ CompareAndSetMode = "ifeq"
	// CompareAndSetLua uses an atomic Lua script compatible with Valkey 7.2.
	CompareAndSetLua CompareAndSetMode = "lua"
)

// Config is Valkey client configuration loaded from environment or YAML with
// a service prefix such as "TASKS_". An empty address disables the client.
//
// VALKEY_URL overrides the discrete fields. Its addr parameters select a
// cluster; master_set selects Sentinel. valkeys:// and rediss:// enable TLS.
// skip_verify is rejected; use CAFile for a private CA. Otherwise the discrete
// fields select one standalone server. TLS settings apply to both forms;
// clusters use DB 0.
//
// Keys (with the "TASKS_" prefix as an example):
//
//	TASKS_VALKEY_URL           [url]           connection URL; overrides discrete fields  (default "")
//	TASKS_VALKEY_ADDR          [addr]          host:port                                  (default "")
//	TASKS_VALKEY_USERNAME      [username]      ACL user                                   (default "": the server's default user)
//	TASKS_VALKEY_PASSWORD      [password]      auth password                              (default "")
//	TASKS_VALKEY_DB            [db]            logical database number                    (default 0)
//	TASKS_VALKEY_TLS           [tls]           connect over TLS                           (default false)
//	TASKS_VALKEY_CA_FILE       [ca_file]       PEM bundle that signs the server's cert    (default "": system roots)
//	TASKS_VALKEY_CERT_FILE     [cert_file]     client certificate (PEM), mTLS             (default "")
//	TASKS_VALKEY_KEY_FILE      [key_file]      its private key (PEM)                      (default "")
//	TASKS_VALKEY_DIAL_TIMEOUT  [dial_timeout]  connection dial timeout                    (default "5s")
//	TASKS_VALKEY_OP_TIMEOUT    [op_timeout]    per-command deadline                       (default "500ms")
//	TASKS_VALKEY_COMPARE_AND_SET [compare_and_set] Replace strategy: ifeq or lua          (default "ifeq")
//
// Connections (see the fields for what each bounds):
//
//	TASKS_VALKEY_PIPELINE_CONNS     [pipeline_conns]     shared pipelined connections, a power of two   (default 4)
//	TASKS_VALKEY_POOL_SIZE          [pool_size]          dedicated connections, at most                 (default 32)
//	TASKS_VALKEY_POOL_MIN_IDLE      [pool_min_idle]      idle dedicated connections kept open           (default 0)
//	TASKS_VALKEY_POOL_IDLE_TIMEOUT  [pool_idle_timeout]  close an idle dedicated connection after; 0 = never  (default "5m")
//	TASKS_VALKEY_CONN_WRITE_TIMEOUT [conn_write_timeout] a connection silent for this long is dead      (default "10s")
//	TASKS_VALKEY_CONN_LIFETIME      [conn_lifetime]      recycle a pipelined connection after; 0 = never (default "1h")
type Config struct {
	// URL holds the password, hence the type: no formatter or logger prints it.
	URL      secret.String `env:"VALKEY_URL" yaml:"url"`
	Addr     string        `env:"VALKEY_ADDR" yaml:"addr"`
	Username string        `env:"VALKEY_USERNAME" yaml:"username"`
	Password secret.String `env:"VALKEY_PASSWORD" yaml:"password"`
	DB       int           `env:"VALKEY_DB" envDefault:"0" yaml:"db"`
	// TLS enables TLS with either configuration form and verifies the dialled host.
	TLS bool `env:"VALKEY_TLS" envDefault:"false" yaml:"tls"`
	// CAFile replaces system roots with a PEM bundle and requires TLS.
	CAFile string `env:"VALKEY_CA_FILE" yaml:"ca_file"`
	// CertFile and KeyFile configure mTLS as a pair and are read at startup.
	CertFile    string        `env:"VALKEY_CERT_FILE" secret:"false" yaml:"cert_file"`
	KeyFile     string        `env:"VALKEY_KEY_FILE" secret:"false" yaml:"key_file"`
	DialTimeout time.Duration `env:"VALKEY_DIAL_TIMEOUT" envDefault:"5s" yaml:"dial_timeout"`
	// OpTimeout bounds Cache methods, except readiness and subscriptions.
	// Commands are not retried; callers may treat timeout as a cache miss.
	OpTimeout time.Duration `env:"VALKEY_OP_TIMEOUT" envDefault:"500ms" yaml:"op_timeout"`
	// CompareAndSet chooses how [Cache.Replace] is implemented. IFEQ needs
	// Valkey 8.1; Lua works with Valkey 7.2 and needs EVAL in the user's ACL.
	CompareAndSet CompareAndSetMode `env:"VALKEY_COMPARE_AND_SET" envDefault:"ifeq" yaml:"compare_and_set"`

	// PipelineConns is the fixed shared-connection count. It must be a power
	// of two up to 256; increase it for write-path CPU contention.
	PipelineConns int `env:"VALKEY_PIPELINE_CONNS" envDefault:"4" yaml:"pipeline_conns"`
	// PoolSize bounds dedicated connections used by blocking calls, large
	// pipelines, and Dedicated/Dedicate. Size it for concurrent blocking calls;
	// the server maximum is PipelineConns + PoolSize. This package enforces the
	// bound and rejects streaming calls, which would bypass it.
	PoolSize int `env:"VALKEY_POOL_SIZE" envDefault:"32" yaml:"pool_size"`
	// PoolMinIdle is how many idle dedicated connections survive
	// PoolIdleTimeout; PoolIdleTimeout closes the rest (0: an opened
	// connection is kept until Close).
	PoolMinIdle     int           `env:"VALKEY_POOL_MIN_IDLE" envDefault:"0" yaml:"pool_min_idle"`
	PoolIdleTimeout time.Duration `env:"VALKEY_POOL_IDLE_TIMEOUT" envDefault:"5m" yaml:"pool_idle_timeout"`
	// ConnWriteTimeout is the read/write deadline of every connection and the
	// interval of the client's background PING: a peer that went silent (a
	// dropped route, a paused server) is detected and the connection replaced
	// after about this long. OpTimeout bounds what a caller waits; this bounds
	// how long the client keeps using a dead connection.
	ConnWriteTimeout time.Duration `env:"VALKEY_CONN_WRITE_TIMEOUT" envDefault:"10s" yaml:"conn_write_timeout"`
	// ConnLifetime recycles a pipelined connection at this age, so the client
	// follows a DNS change or a rebalanced proxy without a restart (0: never).
	// A command caught by the swap is re-sent on the new connection by the
	// library, not failed. Dedicated connections are not recycled while in use.
	ConnLifetime time.Duration `env:"VALKEY_CONN_LIFETIME" envDefault:"1h" yaml:"conn_lifetime"`
}

// Defaults for a hand-built Config that leaves a field zero. PoolMinIdle,
// PoolIdleTimeout and ConnLifetime have a meaningful zero ("none", "never")
// and are taken as written; [LoadConfig] and YAML default them as documented.
const (
	defaultOpTimeout        = 500 * time.Millisecond
	defaultDialTimeout      = 5 * time.Second
	defaultPipelineConns    = 4
	defaultPoolSize         = 32
	defaultConnWriteTimeout = 10 * time.Second
	defaultSentinelRefresh  = 5 * time.Second
	maxPipelineConns        = 1 << valkeygo.MaxPipelineMultiplex
)

// ErrConfig marks a Config that cannot be used; [Config.Validate],
// [LoadConfigFrom] and [New] return it wrapped, naming the field.
var ErrConfig = errors.New("valkey: invalid config")

// withDefaults fills the zero fields that have no meaningful zero.
func (c Config) withDefaults() Config {
	if c.DialTimeout == 0 {
		c.DialTimeout = defaultDialTimeout
	}

	if c.OpTimeout == 0 {
		c.OpTimeout = defaultOpTimeout
	}

	if c.CompareAndSet == "" {
		c.CompareAndSet = CompareAndSetIFEQ
	}

	if c.PipelineConns == 0 {
		c.PipelineConns = defaultPipelineConns
	}

	if c.PoolSize == 0 {
		c.PoolSize = defaultPoolSize
	}

	if c.ConnWriteTimeout == 0 {
		c.ConnWriteTimeout = defaultConnWriteTimeout
	}

	return c
}

// Validate reports why [New] would reject the Config without dialling, or
// nil: everything New checks before it connects is checked here, the URL and
// the TLS files (which are read) included. A Config without an address is
// rejected like any other — a service that treats the cache as optional asks
// [Config.Configured] first.
func (c Config) Validate() error {
	_, err := c.clientOption()

	return err
}

// validate rejects what the library would silently reinterpret: a negative
// pool size means "1024" to it, a multiplex above its limit is an error only
// at connect, and a negative duration means "off".
func (c Config) validate() error {
	if c.DB < 0 {
		return fmt.Errorf("%w: db must not be negative, got %d", ErrConfig, c.DB)
	}

	if c.DialTimeout < 0 {
		return fmt.Errorf("%w: dial_timeout must be positive, got %s", ErrConfig, c.DialTimeout)
	}

	if c.OpTimeout < 0 {
		return fmt.Errorf("%w: op_timeout must be positive, got %s", ErrConfig, c.OpTimeout)
	}

	if c.CompareAndSet != CompareAndSetIFEQ && c.CompareAndSet != CompareAndSetLua {
		return fmt.Errorf("%w: compare_and_set must be %q or %q, got %q", ErrConfig, CompareAndSetIFEQ, CompareAndSetLua, c.CompareAndSet)
	}

	if c.PipelineConns < 1 || c.PipelineConns > maxPipelineConns || bits.OnesCount(uint(c.PipelineConns)) != 1 {
		return fmt.Errorf("%w: pipeline_conns must be a power of two from 1 to %d, got %d", ErrConfig, maxPipelineConns, c.PipelineConns)
	}

	if c.PoolSize < 1 {
		return fmt.Errorf("%w: pool_size must be positive, got %d", ErrConfig, c.PoolSize)
	}

	if c.PoolMinIdle < 0 || c.PoolMinIdle > c.PoolSize {
		return fmt.Errorf("%w: pool_min_idle must be between 0 and pool_size (%d), got %d", ErrConfig, c.PoolSize, c.PoolMinIdle)
	}

	if c.PoolIdleTimeout < 0 {
		return fmt.Errorf("%w: pool_idle_timeout must not be negative, got %s", ErrConfig, c.PoolIdleTimeout)
	}

	if c.ConnWriteTimeout < 0 {
		return fmt.Errorf("%w: conn_write_timeout must be positive, got %s", ErrConfig, c.ConnWriteTimeout)
	}

	if c.ConnLifetime < 0 {
		return fmt.Errorf("%w: conn_lifetime must not be negative, got %s", ErrConfig, c.ConnLifetime)
	}

	return nil
}

// LoadConfig parses a [Config] from the environment using the given key prefix
// (use "" for no prefix). Every field but the address is defaulted. A Config
// with an address is validated ([Config.Validate]); one without is returned
// as read — it means "no Valkey" ([Config.Configured]).
func LoadConfig(prefix string) (Config, error) { return LoadConfigFrom(prefix, nil) }

// LoadConfigFrom is [LoadConfig] with an explicit environment; nil uses the process environment.
func LoadConfigFrom(prefix string, environ map[string]string) (Config, error) {
	var cfg Config
	if err := env.ParseWithOptions(&cfg, env.Options{Prefix: prefix, Environment: environ}); err != nil {
		return Config{}, fmt.Errorf("%w: parse (prefix %q): %w", ErrConfig, prefix, err)
	}

	if cfg.Configured() {
		if err := cfg.Validate(); err != nil {
			return Config{}, fmt.Errorf("%w (prefix %q)", err, prefix)
		}
	}

	return cfg, nil
}

// Configured reports whether an address is set (VALKEY_URL or VALKEY_ADDR):
// the switch for a service that runs without a cache when there is none.
func (c Config) Configured() bool { return !c.URL.IsZero() || c.Addr != "" }

// clientOption translates the Config into a valkey-go ClientOption, preferring
// the URL form when present. The connection settings apply to both forms and
// win over a URL's own dial_timeout / write_timeout parameters.
func (c Config) clientOption() (valkeygo.ClientOption, error) {
	if !c.Configured() {
		return valkeygo.ClientOption{}, fmt.Errorf("%w: VALKEY_URL or VALKEY_ADDR must be set", ErrConfig)
	}

	c = c.withDefaults()
	if err := c.validate(); err != nil {
		return valkeygo.ClientOption{}, err
	}

	opt := valkeygo.ClientOption{
		InitAddress: []string{c.Addr},
		Username:    c.Username,
		Password:    c.Password.Expose(),
		SelectDB:    c.DB,
	}

	if !c.URL.IsZero() {
		var err error
		if opt, err = parseClientURL(c.URL.Expose()); err != nil {
			return valkeygo.ClientOption{}, err
		}

		if len(opt.InitAddress) > 1 && opt.SelectDB != 0 {
			return valkeygo.ClientOption{}, fmt.Errorf("%w: a cluster supports only db 0", ErrConfig)
		}
	}

	if c.TLS && opt.TLSConfig == nil {
		// No ServerName: the dialer takes it from the address.
		opt.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	if c.CAFile != "" {
		if opt.TLSConfig == nil {
			return valkeygo.ClientOption{}, fmt.Errorf("%w: ca_file is set but TLS is off: set tls or use a valkeys:// URL", ErrConfig)
		}

		pool, err := secret.CertPool(c.CAFile)
		if err != nil {
			return valkeygo.ClientOption{}, fmt.Errorf("%w: ca_file: %w", ErrConfig, err)
		}

		opt.TLSConfig.RootCAs = pool
	}

	if c.CertFile != "" || c.KeyFile != "" {
		if c.CertFile == "" || c.KeyFile == "" {
			return valkeygo.ClientOption{}, fmt.Errorf("%w: cert_file and key_file must be set together", ErrConfig)
		}

		if opt.TLSConfig == nil {
			return valkeygo.ClientOption{}, fmt.Errorf("%w: cert_file is set but TLS is off: set tls or use a valkeys:// URL", ErrConfig)
		}

		pair, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
		if err != nil {
			return valkeygo.ClientOption{}, fmt.Errorf("%w: cert_file / key_file: %w", ErrConfig, err)
		}

		opt.TLSConfig.Certificates = []tls.Certificate{pair}
	}

	if opt.TLSConfig != nil {
		// Cluster discovery and Sentinel switch the target: each dial must derive
		// ServerName from the address it actually connects to, not the first seed.
		opt.TLSConfig.ServerName = ""
	}

	if opt.Sentinel.MasterSet != "" {
		// A missed +switch-master event must not pin the client to a demoted primary.
		opt.Sentinel.TopologyRefreshInterval = defaultSentinelRefresh

		opt.Sentinel.Dialer.Timeout = c.DialTimeout
		if opt.TLSConfig != nil {
			opt.Sentinel.TLSConfig = opt.TLSConfig.Clone()
		}
	}

	opt.Dialer.Timeout = c.DialTimeout
	// The library takes the count as a power: 0 is "pick by GOMAXPROCS" and
	// only a negative value means one connection.
	opt.PipelineMultiplex = bits.TrailingZeros(uint(c.PipelineConns))
	if c.PipelineConns == 1 {
		opt.PipelineMultiplex = -1
	}

	opt.BlockingPoolSize = c.PoolSize
	opt.BlockingPipeline = blockingPipeline
	opt.BlockingPoolMinSize = c.PoolMinIdle
	opt.BlockingPoolCleanup = c.PoolIdleTimeout
	// UPSTREAM-WORKAROUND(valkey-go ≤ 1.0.79): disable read-only retries,
	// which can recycle a command while its previous connection still reads it
	// (docs/UPSTREAM-WORKAROUNDS.md). TestReadsUnderConnectionFaultsDoNotRace
	// covers this. Callers already treat a failed read as a miss.
	opt.DisableRetry = true
	opt.ConnWriteTimeout = c.ConnWriteTimeout
	opt.ConnLifetime = c.ConnLifetime

	return opt, nil
}

func parseClientURL(rawURL string) (valkeygo.ClientOption, error) {
	parsed, parseErr := url.Parse(rawURL)
	if parseErr == nil && parsed.Query().Has("skip_verify") {
		return valkeygo.ClientOption{}, fmt.Errorf("%w: url skip_verify is not supported: certificate verification cannot be disabled; use ca_file to trust a private CA", ErrConfig)
	}

	opt, err := valkeygo.ParseURL(rawURL)
	if err != nil {
		// Parser errors may quote the URL and expose its password.
		return valkeygo.ClientOption{}, fmt.Errorf("%w: url is not usable: want valkey[s]://[user:password@]host:port[/db] "+
			"with the special characters of the password percent-encoded (the parser's message is withheld: it quotes the URL)", ErrConfig)
	}

	return opt, nil
}

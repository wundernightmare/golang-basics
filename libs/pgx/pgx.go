package pgx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/multitracer"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/puddle/v2"
)

// DB is a concurrent pgx pool with health checks, metrics, and query tracing.
// Build it with [New] and label operations with [WithOperation].
type DB struct {
	pool      *pgxpool.Pool
	log       *slog.Logger
	metrics   *queryMetrics
	opTimeout time.Duration
}

// ErrClosed is what a call on a closed [DB] fails with — through [DB.Conn],
// [DB.InTx], [DB.ReadyCheck] or the pool of [DB.Pool]: errors.Is(err,
// ErrClosed). It is the pool's own error, so calls that never pass through
// this package report it too.
var ErrClosed = puddle.ErrClosedPool

// New validates cfg, opens and pings a pool, and verifies configured session
// timeouts took effect. A pooler that discards them causes [ErrGuardRailOff].
// Nonzero fields override DSN settings. The caller must call [DB.Close].
func New(ctx context.Context, cfg Config, log *slog.Logger, opts ...Option) (*DB, error) {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	db, poolCfg, err := open(ctx, cfg, log, opts...)
	if err != nil {
		return nil, err
	}

	pingCtx, cancel := context.WithTimeout(ctx, poolCfg.ConnConfig.ConnectTimeout)
	defer cancel()

	if err := db.pool.Ping(pingCtx); err != nil {
		db.pool.Close()
		return nil, fmt.Errorf("pgx: initial ping: %w", err)
	}

	if err := verifyGuardRails(pingCtx, db.pool, cfg, log); err != nil {
		db.pool.Close()
		return nil, err
	}

	// Log what the DSN resolved to, not the discrete fields: with
	// DATABASE_URL set those are ignored and would name the wrong server.
	log.InfoContext(ctx, "postgres pool ready",
		"host", poolCfg.ConnConfig.Host, "port", poolCfg.ConnConfig.Port,
		"database", poolCfg.ConnConfig.Database, "max_conns", poolCfg.MaxConns,
		"statement_timeout", cfg.StatementTimeout.String())

	return db, nil
}

// open builds the DB without touching the network: pgxpool dials on first
// use.
func open(ctx context.Context, cfg Config, log *slog.Logger, opts ...Option) (*DB, *pgxpool.Config, error) {
	var applied options
	for _, opt := range opts {
		opt(&applied)
	}

	poolCfg, err := cfg.poolConfig()
	if err != nil {
		return nil, nil, err
	}

	// Tracing and metrics: a span per query/batch/copy/prepare/connect, child
	// of whatever span is in the query context (no-op provider → no cost
	// beyond the hook call), and the query duration / error metrics beside it.
	metrics := newQueryMetrics()

	var traceOpts []otelpgx.Option
	if applied.tp != nil {
		traceOpts = append(traceOpts, otelpgx.WithTracerProvider(applied.tp))
	}

	poolCfg.ConnConfig.Tracer = multitracer.New(otelpgx.NewTracer(traceOpts...), metrics)

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("pgx: build pool: %w", err)
	}

	return &DB{pool: pool, log: log, metrics: metrics, opTimeout: cfg.OpTimeout}, poolCfg, nil
}

// readyCheckTimeout bounds the ping of [DB.ReadyCheck] whatever the caller's
// context allows. Under libs/httpx it is the tighter of two bounds for as
// long as HEALTH_CHECK_TIMEOUT is above it (its default is): the check then
// fails with its own "postgres unreachable", not with httpx's "check did not
// return".
const readyCheckTimeout = 2 * time.Second

// ErrGuardRailOff is returned by [New] when a session timeout the config asks
// for is switched off on the connection the server handed out.
var ErrGuardRailOff = errors.New("pgx: a configured session timeout is not in effect")

// verifyGuardRails rejects configured timeouts discarded by a pooler. Values
// set differently on the role or database are logged and preserved.
func verifyGuardRails(ctx context.Context, pool *pgxpool.Pool, cfg Config, log *slog.Logger) error {
	for name, want := range cfg.runtimeParams() {
		var got string
		// current_setting with a literal name: a SHOW cannot be parameterised
		// and this must work through the simplest of proxies.
		if err := pool.QueryRow(ctx, `SELECT (extract(epoch FROM current_setting('`+name+`')::interval) * 1000)::bigint::text`,
			pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil {
			return fmt.Errorf("pgx: read %s: %w", name, err)
		}

		switch got {
		case want:
		case "0":
			return fmt.Errorf("%w: %s is off on the server though the config sets %sms — a pooler dropping startup parameters? "+
				"Set it on the role or database (ALTER ROLE … SET %s) and zero it here, or stop the pooler from ignoring it",
				ErrGuardRailOff, name, want, name)
		default:
			log.WarnContext(ctx, "pgx: session timeout differs from the config; the server's value stands",
				"parameter", name, "configured_ms", want, "effective_ms", got)
		}
	}

	return nil
}

// Pool returns the underlying pgx pool so services can run queries, batches and
// transactions with the full pgx API. It is the raw pool: DB_OP_TIMEOUT does
// not apply to calls made on it, only the context they are given does.
func (db *DB) Pool() *pgxpool.Pool { return db.pool }

// ReadyCheck pings under readyCheckTimeout and distinguishes pool exhaustion
// from an unreachable database.
func (db *DB) ReadyCheck() func(ctx context.Context) error {
	return func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, readyCheckTimeout)
		defer cancel()

		if err := db.pool.Ping(ctx); err != nil {
			if stat := db.pool.Stat(); errors.Is(err, context.DeadlineExceeded) && stat.AcquiredConns() >= stat.MaxConns() {
				return fmt.Errorf("postgres pool exhausted (%d of %d connections in use): %w",
					stat.AcquiredConns(), stat.MaxConns(), err)
			}

			return fmt.Errorf("postgres unreachable: %w", err)
		}

		return nil
	}
}

// Close releases every connection in the pool. It blocks until in-use
// connections are returned, so call it from the service's shutdown path.
// Calling it again is a no-op; any other call after it fails with
// [ErrClosed].
func (db *DB) Close() { db.pool.Close() }

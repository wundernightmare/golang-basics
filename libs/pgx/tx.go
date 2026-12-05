package pgx

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- jitter, predictability is harmless
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// rollbackTimeout bounds the rollback of a unit whose context is already
// cancelled: the rollback runs detached from it, and must not hang on a
// connection that is gone.
const rollbackTimeout = 5 * time.Second

// retryBackoff is the upper bound of the random pause before the first retry
// of a unit (see [WithRetry]); it grows linearly with the attempt.
const retryBackoff = 10 * time.Millisecond

// SQLSTATE codes after which the same transaction may succeed when run again.
const (
	codeSerializationFailure = "40001"
	codeDeadlockDetected     = "40P01"
)

// ErrTxOptions rejects nested [WithRetry] or isolation stricter than the outer
// transaction, preventing silently weaker guarantees.
var ErrTxOptions = errors.New("pgx: nested unit of work asks for more than the outer transaction gives")

// Querier is what a repository runs its statements on: the part of the pgx
// API a pool and a transaction share. [DB.Conn] returns the right one for a
// context, so the same repository method works inside a unit of work and
// outside of one.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
	CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, rows pgx.CopyFromSource) (int64, error)
}

// TxOption configures a unit of work started by [DB.InTx].
type TxOption func(*txOptions)

type txOptions struct {
	tx        pgx.TxOptions
	attempts  int
	savepoint bool
}

// WithIsolation sets the isolation level of the transaction (the server
// default, READ COMMITTED, otherwise).
func WithIsolation(level pgx.TxIsoLevel) TxOption {
	return func(o *txOptions) { o.tx.IsoLevel = level }
}

// ReadOnly makes the transaction READ ONLY: a write in it is an error.
func ReadOnly() TxOption {
	return func(o *txOptions) { o.tx.AccessMode = pgx.ReadOnly }
}

// WithRetry runs the unit up to attempts times in total when it fails with a
// serialization failure or a deadlock (SQLSTATE 40001, 40P01) — the two
// errors PostgreSQL returns for a transaction that is correct and merely lost
// a race. Each attempt is a new transaction and a new call of the function,
// so everything the function does outside the database must be safe to do
// again; [DB.AfterCommit] hooks of a failed attempt are dropped.
func WithRetry(attempts int) TxOption {
	return func(o *txOptions) { o.attempts = attempts }
}

// WithSavepoint makes an [DB.InTx] that is called inside another unit run in
// a savepoint: when its function fails, only its own statements (and
// [DB.AfterCommit] hooks) are rolled back, and the outer unit may carry on.
// Without it a nested InTx simply joins the outer transaction. It has no
// effect on an outermost InTx.
func WithSavepoint() TxOption {
	return func(o *txOptions) { o.savepoint = true }
}

// isolationRank orders the levels by what they guarantee; the empty level is
// the server default, READ COMMITTED unless the database was told otherwise.
func isolationRank(level pgx.TxIsoLevel) int {
	const (
		readUncommitted = iota
		readCommitted
		repeatableRead
		serializable
	)

	switch level {
	case pgx.ReadUncommitted:
		return readUncommitted
	case pgx.RepeatableRead:
		return repeatableRead
	case pgx.Serializable:
		return serializable
	case pgx.ReadCommitted:
		return readCommitted
	default:
		return readCommitted
	}
}

// unit is one transaction (or savepoint) in flight and what has to happen
// once it is durable.
type unit struct {
	tx        pgx.Tx
	isolation pgx.TxIsoLevel // of the outermost transaction

	mu    sync.Mutex
	hooks []func(context.Context)
}

func (u *unit) add(hooks ...func(context.Context)) {
	u.mu.Lock()
	defer u.mu.Unlock()

	u.hooks = append(u.hooks, hooks...)
}

func (u *unit) take() []func(context.Context) {
	u.mu.Lock()
	defer u.mu.Unlock()

	hooks := u.hooks
	u.hooks = nil

	return hooks
}

// unitKey is per DB: a unit of one database is invisible to another.
type unitKey struct{ db *DB }

func (db *DB) unit(ctx context.Context) *unit {
	u, _ := ctx.Value(unitKey{db: db}).(*unit)

	return u
}

// Conn selects the transaction associated with ctx by [DB.InTx], or the pool.
// DB_OP_TIMEOUT bounds connection acquisition, statements, and result reading
// in addition to ctx. Failures before acquisition increment db_query_errors_total.
func (db *DB) Conn(ctx context.Context) Querier {
	var q Querier = db.pool
	if u := db.unit(ctx); u != nil {
		q = u.tx
	}

	return conn{q: q, db: db}
}

// InTx runs work in one transaction through [DB.Conn], committing on nil and
// rolling back on error or panic. The work error is returned unchanged.
//
// Nested calls join the outer transaction. They reject stricter isolation and
// [WithRetry] with [ErrTxOptions]; nested [ReadOnly] is not enforced. Propagate
// nested errors unless using [WithSavepoint]. Unit contexts are single-goroutine
// because pgx connections do not support concurrent use.
//
// A lost connection during commit leaves the outcome unknown and skips hooks.
// DB_OP_TIMEOUT separately bounds begin, commit, and DB.Conn statements.
func (db *DB) InTx(ctx context.Context, work func(ctx context.Context) error, opts ...TxOption) error {
	var applied txOptions
	for _, opt := range opts {
		opt(&applied)
	}

	if parent := db.unit(ctx); parent != nil {
		switch {
		case applied.attempts > 1:
			return fmt.Errorf("%w: WithRetry inside a unit", ErrTxOptions)
		case isolationRank(applied.tx.IsoLevel) > isolationRank(parent.isolation):
			return fmt.Errorf("%w: isolation %q inside %q", ErrTxOptions, applied.tx.IsoLevel, parent.isolation)
		case !applied.savepoint:
			return work(ctx)
		}

		hooks, err := db.run(ctx, parent.isolation, parent.tx.Begin, work)
		parent.add(hooks...) // none on error

		return err
	}

	begin := func(ctx context.Context) (pgx.Tx, error) { return db.pool.BeginTx(ctx, applied.tx) }

	for attempt := 1; ; attempt++ {
		hooks, err := db.run(ctx, applied.tx.IsoLevel, begin, work)
		if err == nil {
			for _, hook := range hooks {
				hook(ctx)
			}

			return nil
		}

		if attempt >= applied.attempts || !retryable(err) || !pause(ctx, attempt) {
			return err
		}
	}
}

// AfterCommit runs fn after the unit commits, or immediately outside one.
// Hooks run in registration order on the InTx caller's goroutine and context.
// They cannot fail the committed unit; a panic skips later hooks. Hooks are
// not durable: required side effects belong in the transaction, such as an
// outbox row.
func (db *DB) AfterCommit(ctx context.Context, fn func(ctx context.Context)) {
	if u := db.unit(ctx); u != nil {
		u.add(fn)

		return
	}

	fn(ctx)
}

// run executes work in the transaction begin opens and returns the hooks it
// registered, for the caller to run (outermost) or pass up (savepoint).
func (db *DB) run(
	ctx context.Context,
	isolation pgx.TxIsoLevel,
	begin func(context.Context) (pgx.Tx, error),
	work func(context.Context) error,
) ([]func(context.Context), error) {
	bctx, cancel := db.bound(ctx)
	bctx, try := watch(bctx)
	tx, err := begin(bctx)

	cancel()

	if err != nil {
		db.metrics.missed(try, "begin")

		return nil, fmt.Errorf("pgx: begin: %w", err)
	}

	defer func() { // also the path a panic in work takes
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()

		// ErrTxClosed is the no-op after a commit. Anything else is a
		// connection that could not be told to roll back: the server ends
		// the transaction when it notices, but it is worth a line.
		if err := tx.Rollback(rctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			db.log.WarnContext(ctx, "pgx: rollback failed", "err", err)
		}
	}()

	current := &unit{tx: tx, isolation: isolation}

	if err := work(context.WithValue(ctx, unitKey{db: db}, current)); err != nil {
		return nil, err
	}

	cctx, cancel := db.bound(ctx)
	defer cancel()

	if err := tx.Commit(cctx); err != nil {
		return nil, fmt.Errorf("pgx: commit: %w", err)
	}

	return current.take(), nil
}

// retryable reports whether err is PostgreSQL telling a correct transaction
// to try again.
func retryable(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}

	return pgErr.Code == codeSerializationFailure || pgErr.Code == codeDeadlockDetected
}

// pause waits a random time before retry number attempt, so that the units
// that collided do not collide again in step; false when ctx ended first.
func pause(ctx context.Context, attempt int) bool {
	timer := time.NewTimer(rand.N(time.Duration(attempt) * retryBackoff)) //nolint:gosec // G404: jitter, predictability is harmless
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Package pgx wraps pgxpool with configuration, verified server-side timeouts,
// client deadlines, health checks, tracing, metrics, transactions, and SQL
// migrations. [DB.InTx] supplies the transaction boundary; [DB.Conn] selects
// its transaction or the pool, and [DB.AfterCommit] defers side effects.
//
// Query building and domain models belong to services. Import the underlying
// driver as pgxv5 when both packages are needed.
//
// A service typically does:
//
//	//go:embed *.sql
//	var migrations embed.FS
//
//	db, err := pgx.New(ctx, cfg.Postgres, logger)
//	if err != nil { … }
//	defer db.Close()
//	if err := db.Migrate(ctx, migrations); err != nil { … }
//	srv.Health.Register("postgres", db.ReadyCheck())
//	srv.Metrics.Registry.MustRegister(db.Collectors()...)
package pgx

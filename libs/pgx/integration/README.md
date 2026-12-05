# pgx / integration

Integration tests for `pgx` against PostgreSQL, PgBouncer, and network faults.
This separate module keeps test dependencies out of `pgx`.

```sh
just mod libs/pgx/integration test   # from the repo root; needs Docker
go test -race -v ./...               # here
```

About 20 seconds. Skipped under `-short` and without Docker; **failed** when
`CI` is set and a container cannot start. On rootless podman set
`TESTCONTAINERS_RYUK_DISABLED=true` — and read the `-v` output: an `ok` with
`--- SKIP` lines has tested nothing.

## The stack

| Container | Image | Role |
| --- | --- | --- |
| postgres | `postgres:18-alpine` (shared, `libs/testx/containers`) | the database; every test owns a schema |
| postgres-tls | same, a separate fixture | `verify-full` against a per-run CA and server certificate |
| pgbouncer | built from `testdata/pgbouncer/Dockerfile` (1.24), twice: stock and tuned | the pooler in front of it, session and transaction pooling |
| toxiproxy | `ghcr.io/shopify/toxiproxy` (shared) | cuts, delays and black-holes the connection to Postgres |

## What each file owns

| File | |
| --- | --- |
| `pgx_test.go` | `Migrate` (fresh, re-run, concurrent runners, a runner outwaiting the session timeouts, a failing file), session timeouts applied, the password file, spans and metrics, `DB_OP_TIMEOUT` and an exhausted pool |
| `tx_test.go` | the unit of work: commit, rollback, nesting, savepoints, `AfterCommit`, retries on real serialization failures and deadlocks |
| `tx_chaos_test.go` | the unit of work when the connection is lost, the reply to `COMMIT` is lost, the link is slow |
| `pgbouncer_test.go` | the table of `pgx`'s README "Behind PgBouncer", setting by setting |
| `tls_test.go` | `DB_CA_FILE` and `sslmode=verify-full` against a real TLS listener, and rejection without that CA |

What needs no database — configuration, labels, client-side deadlines against
a server that never answers — is in `pgx`'s own unit tests.

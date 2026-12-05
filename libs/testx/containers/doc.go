// Package containers shares one dependency container per test binary. [Main]
// terminates them after the run; tests isolate data with testx.Unique.
// Missing runtimes skip locally but fail in CI.
//
// [Proxied], [ProxyTo], and [Pause] inject network faults and hangs. They restore
// dependencies during cleanup; do not run fault tests in parallel with tests
// requiring a healthy dependency. [Fixture] supports package-specific containers
// and [NewPKI] issues TLS certificates. Import this module from _test files only.
package containers

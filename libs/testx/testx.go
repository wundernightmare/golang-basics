package testx

import (
	"fmt"
	"os"
	"sync/atomic"
)

var seq atomic.Uint64

// Unique returns "<prefix>-<pid>-<n>" for isolating tests on shared
// dependencies. Callers must adapt the name to the dependency's length and
// character rules, including quoting Postgres identifiers.
func Unique(prefix string) string {
	return fmt.Sprintf("%s-%d-%d", prefix, os.Getpid(), seq.Add(1))
}

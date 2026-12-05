// Package offheap implements tiercache L1 with fastcache in 32 MiB increments.
// Memory is outside the Go heap, is not returned to the OS, and must be included
// in container budgets. Entries are at most 65531 bytes and evict oldest-first;
// the on-heap index adds about 16 bytes per entry.
package offheap

import (
	"unsafe"

	"github.com/VictoriaMetrics/fastcache"

	"github.com/wundernightmare/golang-basics/libs/tiercache"
)

// Step is the granularity, and the minimum, of the capacity.
const Step = 32 << 20

// MaxEntry is the largest key+value held: the rings are made of 64 KiB
// chunks, and an entry with its 4 bytes of lengths must be smaller than one
// (fastcache: `4+len(k)+len(v) >= chunkSize` is dropped), hence 5.
const MaxEntry = 64<<10 - 5

type store struct{ cache *fastcache.Cache }

// lend exposes immutable string bytes without allocation. The library copies
// them before retaining or modifying anything; callers must never write them.
func lend(key string) []byte {
	return unsafe.Slice(unsafe.StringData(key), len(key)) //nolint:gosec // G103: a read-only view of an immutable string, see above
}

// New is a [tiercache.StoreFactory].
func New(maxBytes int) tiercache.Store { return store{fastcache.New(maxBytes)} }

func (s store) Get(dst []byte, key string) ([]byte, bool) {
	return s.cache.HasGet(dst, lend(key))
}

// Set deletes what it cannot keep: the library drops an entry over the limit
// and leaves the previous value of its key where it was.
func (s store) Set(key string, value []byte) {
	if len(key)+len(value) > MaxEntry {
		s.cache.Del(lend(key))

		return
	}

	s.cache.Set(lend(key), value)
}

func (s store) Delete(key string) { s.cache.Del(lend(key)) }
func (s store) Reset()            { s.cache.Reset() }
func (store) MaxEntry() int       { return MaxEntry }

// Bytes is what the store has mapped so far.
func (s store) Bytes() int {
	var stats fastcache.Stats

	s.cache.UpdateStats(&stats)

	return int(stats.BytesSize) //nolint:gosec // G115: bounded by the capacity
}

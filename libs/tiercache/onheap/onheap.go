// Package onheap implements tiercache L1 with freecache. Capacity is exact and
// at least 512 KiB, allocated on the Go heap. Entries are limited to 1/1024 of
// capacity less 24 bytes and use approximate LRU eviction. The index adds 1 MiB
// initially and 16 bytes per entry.
package onheap

import (
	"unsafe"

	"github.com/coocood/freecache"

	"github.com/wundernightmare/golang-basics/libs/tiercache"
)

// Min is the least capacity.
const Min = 512 << 10

// An entry is at most a quarter of one of the 256 segments, less its header
// (freecache: `len(key)+len(value) > len(seg.rb.data)/4 - ENTRY_HDR_SIZE` is
// refused).
const (
	segments   = 256
	entryShare = 4
)

type store struct {
	cache    *freecache.Cache
	capacity int
}

// lend exposes immutable string bytes without allocation. The library copies
// them before retaining or modifying anything; callers must never write them.
func lend(key string) []byte {
	return unsafe.Slice(unsafe.StringData(key), len(key)) //nolint:gosec // G103: a read-only view of an immutable string, see above
}

// New is a [tiercache.StoreFactory].
func New(maxBytes int) tiercache.Store {
	maxBytes = max(maxBytes, Min)

	return store{cache: freecache.NewCache(maxBytes), capacity: maxBytes}
}

func (s store) Get(dst []byte, key string) ([]byte, bool) {
	// The library copies into the buffer it is given when the value fits its
	// capacity — the spare capacity of dst, here — and allocates otherwise.
	// Either way append puts the value after dst: in the first case it is
	// there already, and the copy is of the bytes onto themselves.
	value, err := s.cache.GetWithBuf(lend(key), dst[len(dst):])
	if err != nil {
		return dst, false
	}

	return append(dst, value...), true
}

// Set stores without an expiry of the library's own: a cache's envelope
// carries the deadlines. It deletes what it cannot keep — the library
// refuses an entry over the limit and leaves the previous value of its key.
func (s store) Set(key string, value []byte) {
	if err := s.cache.Set(lend(key), value, 0); err != nil {
		s.cache.Del(lend(key))
	}
}

func (s store) Delete(key string) { s.cache.Del(lend(key)) }
func (s store) Reset()            { s.cache.Clear() }

func (s store) MaxEntry() int {
	return s.capacity/segments/entryShare - freecache.ENTRY_HDR_SIZE
}

// Bytes is the capacity: the rings are allocated in full at construction.
func (s store) Bytes() int { return s.capacity }

package tiercache

// Store is a bounded, concurrent L1 store. storetest.Run verifies custom
// implementations against these requirements:
//
//   - Methods perform no I/O and block only on short internal critical sections.
//   - Keys are non-empty and at most [MaxKeyLen] bytes. Values are arbitrary
//     bytes; empty values are present values.
//   - Get may evict any entry but must never return another or earlier value.
//     Completed Set, Delete, and Reset calls make prior values unreachable.
//   - A Get immediately after Set finds any entry within MaxEntry.
//   - Calls retain no caller buffers and mutate dst only by appending.
//   - Bytes never exceeds the provider's documented capacity.
type Store interface {
	// Get appends the value at key to dst and returns the result, or returns
	// dst as it was and false.
	Get(dst []byte, key string) (value []byte, found bool)
	// Set makes value the value at key, or — when the store has no room for
	// it — leaves key not found. An entry of len(key)+len(value) within
	// MaxEntry is kept.
	Set(key string, value []byte)
	// Delete leaves key not found. Deleting a key that is not there is fine.
	Delete(key string)
	// Reset leaves every key not found. The store stays usable; a store that
	// can hand memory back does it here.
	Reset()
	// MaxEntry is the largest len(key)+len(value) the store keeps: positive,
	// and the same for as long as the store lives. A [Cache] does not offer
	// it more — such an entry is served from L2 and counted.
	MaxEntry() int
	// Bytes is the memory the store holds for its entries now, for the
	// tiercache_l1_bytes gauge: cheap enough to be read on every scrape.
	Bytes() int
}

// StoreFactory builds the [Store] of one cache: offheap.New, onheap.New, or
// a service's own. maxBytes is [Config.MaxBytes], always positive; what a
// store does with a capacity it cannot have exactly (a minimum, a step) is
// for its provider to document.
type StoreFactory func(maxBytes int) Store

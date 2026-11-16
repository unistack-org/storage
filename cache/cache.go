package cache

// Cache is a generic in-memory cache contract. K must be comparable and V
// any type. Implementations are expected to be safe for concurrent use.
//
// The interface is generic (rather than interface{}-based) so that keys and
// values keep their concrete types end to end, avoiding the boxing cost and
// preserving the type safety a non-generic contract would sacrifice.
type Cache[K comparable, V any] interface {
	// Set stores v under k, replacing any previous value.
	Set(k K, v V) error
	// Get returns the value stored under k, or an error if k is absent.
	Get(k K) (V, error)
	// Exists reports whether k is present, without affecting recency.
	Exists(k K) (bool, error)
	// Del removes k from the cache.
	Del(k K) error
	// Keys returns the keys currently held.
	Keys() ([]K, error)
	// Purge removes all entries.
	Purge() error
	// Size returns the number of entries currently held.
	Size() int
	// OnEvict registers a callback invoked when an entry is evicted.
	OnEvict(func(k K, v V)) error
}

// Dummy is a no-op Cache, useful as a placeholder or for testing.
type Dummy[K comparable, V any] struct{}

func (Dummy[K, V]) Set(K, V) error           { return nil }
func (Dummy[K, V]) Get(K) (V, error)         { var z V; return z, nil }
func (Dummy[K, V]) Exists(K) (bool, error)   { return false, nil }
func (Dummy[K, V]) Del(K) error              { return nil }
func (Dummy[K, V]) Keys() ([]K, error)       { return nil, nil }
func (Dummy[K, V]) Purge() error             { return nil }
func (Dummy[K, V]) Size() int                { return 0 }
func (Dummy[K, V]) OnEvict(func(K, V)) error { return nil }

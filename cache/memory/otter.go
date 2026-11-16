package memory

import (
	otter "github.com/maypok86/otter/v2"
)

// CacheOtter is an in-memory cache backed by maypok86/otter/v2.
//
// otter is a high-performance, frequency-and-recency based cache. It is
// created with a MaximumSize and an optional OnDeletion handler, which we
// wire to the OnEvict callback.
type CacheOtter[K comparable, V any] struct {
	size    int
	c       *otter.Cache[K, V]
	onEvict func(K, V)
}

// NewOtter constructs a CacheOtter with the given capacity.
func NewOtter[K comparable, V any](size int) *CacheOtter[K, V] {
	return &CacheOtter[K, V]{
		size: size,
		c:    newOtter[K, V](size, nil),
	}
}

// newOtter builds an otter cache of the given size, wiring the optional
// eviction callback.
func newOtter[K comparable, V any](size int, onEvict func(K, V)) *otter.Cache[K, V] {
	opts := &otter.Options[K, V]{
		MaximumSize: size,
	}
	if onEvict != nil {
		cb := onEvict
		opts.OnDeletion = func(e otter.DeletionEvent[K, V]) {
			cb(e.Key, e.Value)
		}
	}
	oc, _ := otter.New(opts)
	return oc
}

// OnEvict registers the eviction callback. If the cache was already built
// it is rebuilt so the callback takes effect.
func (c *CacheOtter[K, V]) OnEvict(onEvict func(K, V)) error {
	c.onEvict = onEvict
	c.c = newOtter[K, V](c.size, onEvict)
	return nil
}

func (c *CacheOtter[K, V]) Set(k K, v V) error {
	c.c.Set(k, v)
	return nil
}

func (c *CacheOtter[K, V]) Get(k K) (V, error) {
	v, ok := c.c.GetIfPresent(k)
	if !ok {
		var zero V
		return zero, errNotFound
	}
	return v, nil
}

func (c *CacheOtter[K, V]) Exists(k K) (bool, error) {
	_, ok := c.c.GetIfPresent(k)
	return ok, nil
}

func (c *CacheOtter[K, V]) Del(k K) error {
	c.c.Invalidate(k)
	return nil
}

func (c *CacheOtter[K, V]) Purge() error {
	c.c.InvalidateAll()
	return nil
}

func (c *CacheOtter[K, V]) Keys() ([]K, error) {
	keys := make([]K, 0, c.c.EstimatedSize())
	for k := range c.c.Keys() {
		keys = append(keys, k)
	}
	return keys, nil
}

func (c *CacheOtter[K, V]) Size() int {
	return c.c.EstimatedSize()
}

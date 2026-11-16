package memory

import (
	"errors"

	"github.com/phuslu/lru"
)

// errNotFound is returned by Get when a key is not present in the cache.
var errNotFound = errors.New("failed")

// CacheLRU is an in-memory cache backed by phuslu/lru.
//
// phuslu/lru is a sharded, pre-allocated LRU cache. It does not expose an
// eviction callback, so OnEvict is accepted but not wired to the library.
// It also has no purge method, so Purge rebuilds the underlying cache.
type CacheLRU[K comparable, V any] struct {
	size int
	c    *lru.LRUCache[K, V]
}

// NewLRU constructs a CacheLRU with the given capacity.
func NewLRU[K comparable, V any](size int) *CacheLRU[K, V] {
	return &CacheLRU[K, V]{
		size: size,
		c:    lru.NewLRUCache[K, V](size),
	}
}

// OnEvict is accepted for interface compatibility. phuslu/lru does not
// support eviction callbacks, so the handler is intentionally ignored.
func (c *CacheLRU[K, V]) OnEvict(func(K, V)) error {
	return nil
}

// Purge rebuilds the underlying cache, dropping all entries.
func (c *CacheLRU[K, V]) Purge() error {
	c.c = lru.NewLRUCache[K, V](c.size)
	return nil
}

func (c *CacheLRU[K, V]) Size() int {
	return c.c.Len()
}

func (c *CacheLRU[K, V]) Set(k K, v V) error {
	c.c.Set(k, v)
	return nil
}

func (c *CacheLRU[K, V]) Del(k K) error {
	c.c.Delete(k)
	return nil
}

func (c *CacheLRU[K, V]) Get(k K) (V, error) {
	v, ok := c.c.Get(k)
	if !ok {
		var zero V
		return zero, errNotFound
	}
	return v, nil
}

func (c *CacheLRU[K, V]) Keys() ([]K, error) {
	return c.c.AppendKeys(nil), nil
}

func (c *CacheLRU[K, V]) Exists(k K) (bool, error) {
	_, ok := c.c.Peek(k)
	return ok, nil
}

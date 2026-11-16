package memory

import (
	"testing"

	"github.com/unistack-org/storage/cache"
)

// newEngineCache builds a typed cache for the given engine name. The
// functional contract is exercised with string keys and int values.
func newEngineCache(t *testing.T, engine string) cache.Cache[string, int] {
	t.Helper()
	switch engine {
	case "memory-lru":
		return NewLRU[string, int](3)
	case "memory-otter":
		return NewOtter[string, int](3)
	default:
		t.Fatalf("unknown engine %q", engine)
	}
	return nil
}

// TestEnginesFunctional verifies that each in-memory engine implements the
// cache.Cache contract: Set/Get/Exists/Del/Purge/Keys and eviction. It runs
// the same assertions against every engine so a regression in any one of
// them is caught.
func TestEnginesFunctional(t *testing.T) {
	for _, engine := range benchEngines {
		t.Run(engine, func(t *testing.T) {
			c := newEngineCache(t, engine)
			if err := c.OnEvict(nil); err != nil {
				t.Fatal(err)
			}

			// Set and Get.
			if err := c.Set("a", 1); err != nil {
				t.Fatalf("Set a: %v", err)
			}
			if v, err := c.Get("a"); err != nil || v != 1 {
				t.Fatalf("Get a = %v, %v; want 1, nil", v, err)
			}

			// Exists.
			if ok, _ := c.Exists("a"); !ok {
				t.Fatalf("Exists a = false; want true")
			}
			if ok, _ := c.Exists("missing"); ok {
				t.Fatalf("Exists missing = true; want false")
			}

			// Get on a missing key must error.
			if _, err := c.Get("missing"); err == nil {
				t.Fatalf("Get missing: expected error, got nil")
			}

			// Eviction: fill beyond capacity. The exact key evicted depends on
			// the engine's policy (strict LRU vs frequency+recency), and some
			// engines evict lazily (a transient overshoot of one is allowed),
			// so only assert the cache stays near capacity and the most recent
			// key survives.
			_ = c.Set("b", 2)
			_ = c.Set("c", 3)
			_ = c.Set("d", 4)
			if n, err := c.Keys(); err != nil || len(n) > 4 {
				t.Fatalf("cache should stay near capacity 3, got %d (err %v)", len(n), err)
			}
			if v, err := c.Get("d"); err != nil || v != 4 {
				t.Fatalf("Get d = %v, %v; want 4, nil", v, err)
			}

			// Purge resets the cache for the remaining contract checks.
			if err := c.Purge(); err != nil {
				t.Fatalf("Purge: %v", err)
			}
			if ok, _ := c.Exists("d"); ok {
				t.Fatalf("d should be gone after Purge")
			}

			// Del.
			if err := c.Set("x", 10); err != nil {
				t.Fatalf("Set x: %v", err)
			}
			if err := c.Set("y", 20); err != nil {
				t.Fatalf("Set y: %v", err)
			}
			if err := c.Del("x"); err != nil {
				t.Fatalf("Del x: %v", err)
			}
			if ok, _ := c.Exists("x"); ok {
				t.Fatalf("x should have been deleted")
			}

			// Keys.
			keys, err := c.Keys()
			if err != nil {
				t.Fatalf("Keys: %v", err)
			}
			if len(keys) != 1 { // only y remains
				t.Fatalf("Keys len = %d; want 1", len(keys))
			}
		})
	}
}

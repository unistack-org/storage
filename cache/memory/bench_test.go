package memory

import (
	"fmt"
	"testing"

	"github.com/unistack-org/storage/cache"
)

// These benchmarks compare the two in-memory cache implementations:
//
//   - "memory-lru"   -> phuslu/lru
//   - "memory-otter" -> maypok86/otter/v2
//
// under a mixed read/write workload. The working set (benchKeySpace) is
// larger than the cache capacity (benchCacheSize) so that eviction is
// exercised, which is the realistic regime for an in-memory cache.
//
// Keys and values are concrete string types, exercising the generic
// cache.Cache[string, string] contract end to end (no interface{} boxing).

const (
	benchKeySpace  = 10000 // distinct keys in the working set
	benchCacheSize = 1000  // cache capacity (10% of the working set -> eviction)
)

var benchEngines = []string{"memory-lru", "memory-otter"}

var benchKeys = func() []string {
	keys := make([]string, benchKeySpace)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
	}
	return keys
}()

var benchValues = func() []string {
	vals := make([]string, benchKeySpace)
	for i := range vals {
		vals[i] = fmt.Sprintf("value-%d", i)
	}
	return vals
}()

// newBenchCache builds a typed cache of the given engine. OnEvict is called
// for every engine so that all engines are driven through the same
// interface.
func newBenchCache(b *testing.B, engine string) cache.Cache[string, string] {
	b.Helper()
	var c cache.Cache[string, string]
	switch engine {
	case "memory-lru":
		c = NewLRU[string, string](benchCacheSize)
	case "memory-otter":
		c = NewOtter[string, string](benchCacheSize)
	default:
		b.Fatalf("unknown engine %q", engine)
	}
	if err := c.OnEvict(nil); err != nil {
		b.Fatal(err)
	}
	return c
}

// prefill loads the whole working set so the cache reaches a steady state
// (full, evicting) before the timed section.
func prefill(c cache.Cache[string, string]) {
	for i := range benchKeys {
		_ = c.Set(benchKeys[i], benchValues[i])
	}
}

// BenchmarkMixed measures a read-heavy (80% read / 20% write) workload, the
// common case for a read cache that is also updated.
func BenchmarkMixed(b *testing.B) {
	for _, engine := range benchEngines {
		b.Run(engine, func(b *testing.B) {
			c := newBenchCache(b, engine)
			prefill(c)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				k := i % benchKeySpace
				if i%5 == 0 {
					_ = c.Set(benchKeys[k], benchValues[k]) // 20% writes
				} else {
					_, _ = c.Get(benchKeys[k]) // 80% reads
				}
			}
		})
	}
}

// BenchmarkRead measures a pure read workload (all hits/misses over the
// working set, no writes).
func BenchmarkRead(b *testing.B) {
	for _, engine := range benchEngines {
		b.Run(engine, func(b *testing.B) {
			c := newBenchCache(b, engine)
			prefill(c)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = c.Get(benchKeys[i%benchKeySpace])
			}
		})
	}
}

// BenchmarkWrite measures a pure write workload (inserting over the working
// set, which forces eviction once the cache is full).
func BenchmarkWrite(b *testing.B) {
	for _, engine := range benchEngines {
		b.Run(engine, func(b *testing.B) {
			c := newBenchCache(b, engine)
			prefill(c)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = c.Set(benchKeys[i%benchKeySpace], benchValues[i%benchKeySpace])
			}
		})
	}
}

// The parallel benchmarks below exercise the same workloads as their
// sequential counterparts, but with concurrent access from multiple
// goroutines (b.RunParallel). This measures how each implementation scales
// under contention: the reported ns/op is the average per-operation latency
// while the cache is hammered by many goroutines at once, which is the
// realistic regime for a shared in-memory cache. All goroutines cycle over
// the same working set, so hot-key contention is exercised.

// BenchmarkMixedParallel is the parallel version of BenchmarkMixed.
func BenchmarkMixedParallel(b *testing.B) {
	for _, engine := range benchEngines {
		b.Run(engine, func(b *testing.B) {
			c := newBenchCache(b, engine)
			prefill(c)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					k := i % benchKeySpace
					if i%5 == 0 {
						_ = c.Set(benchKeys[k], benchValues[k]) // 20% writes
					} else {
						_, _ = c.Get(benchKeys[k]) // 80% reads
					}
					i++
				}
			})
		})
	}
}

// BenchmarkReadParallel is the parallel version of BenchmarkRead.
func BenchmarkReadParallel(b *testing.B) {
	for _, engine := range benchEngines {
		b.Run(engine, func(b *testing.B) {
			c := newBenchCache(b, engine)
			prefill(c)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					_, _ = c.Get(benchKeys[i%benchKeySpace])
					i++
				}
			})
		})
	}
}

// BenchmarkWriteParallel is the parallel version of BenchmarkWrite.
func BenchmarkWriteParallel(b *testing.B) {
	for _, engine := range benchEngines {
		b.Run(engine, func(b *testing.B) {
			c := newBenchCache(b, engine)
			prefill(c)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					_ = c.Set(benchKeys[i%benchKeySpace], benchValues[i%benchKeySpace])
					i++
				}
			})
		})
	}
}

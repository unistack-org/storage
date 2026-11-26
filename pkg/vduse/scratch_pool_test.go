package vduse

import (
	"runtime"
	"testing"
)

func TestScratchPool(t *testing.T) {
	// Class selection: the smallest class >= n is chosen; n above the
	// largest class returns -1 (plain make, not pooled).
	cases := []struct {
		n    int
		want int // expected class index, -1 for unpooled
	}{
		{1, 0},
		{64 << 10, 0},
		{64<<10 + 1, 1},
		{128 << 10, 1},
		{256 << 10, 2},
		{scratchMaxClass, len(scratchClasses) - 1},
		{scratchMaxClass + 1, -1},
		{maxReqBytes, -1},
	}
	for _, tc := range cases {
		if got := scratchClass(tc.n); got != tc.want {
			t.Errorf("scratchClass(%d) = %d, want %d", tc.n, got, tc.want)
		}
	}

	// getScratch returns exactly the requested length.
	for _, n := range []int{1, 1000, 64 << 10, 1 << 20, scratchMaxClass, scratchMaxClass + 1} {
		b := getScratch(n)
		if len(b) != n {
			t.Errorf("getScratch(%d): len = %d, want %d", n, len(b), n)
		}
		putScratch(b)
	}

	// A pooled get after a put of the same class must reuse the same
	// backing array (no large reallocation). Verify via a marker written
	// before the put and still visible after the get.
	const n = 1 << 20
	b := getScratch(n)
	if len(b) != n {
		t.Fatalf("getScratch(%d): len = %d, want %d", n, len(b), n)
	}
	b[0] = 0xAB
	putScratch(b)
	b2 := getScratch(n)
	if len(b2) != n {
		t.Fatalf("getScratch(%d): len = %d, want %d", n, len(b2), n)
	}
	// Under -race, sync.Pool deliberately discards pooled elements (to
	// surface races that reuse would hide), so the marker can be lost on
	// a fresh buffer. Assert reuse only when the race detector is off.
	if !raceEnabled && b2[0] != 0xAB {
		t.Errorf("pooled buffer not reused: marker 0xAB lost after get")
	}
	putScratch(b2)

	// The get/put cycle must not allocate the large buffer — at most the
	// tiny pool-wrapper header. Bound it well below the buffer size.
	// Under -race the pool discards elements, so the bound would be
	// violated by design; skip it when the race detector is on.
	if !raceEnabled {
		var m0, m1 runtime.MemStats
		runtime.ReadMemStats(&m0)
		for i := 0; i < 100; i++ {
			bb := getScratch(n)
			putScratch(bb)
		}
		runtime.ReadMemStats(&m1)
		perIter := m1.TotalAlloc - m0.TotalAlloc
		if perIter >= uint64(n) {
			t.Errorf("pooled get/put allocated %d bytes over 100 iters (>= buffer size %d); buffer not being reused", perIter, n)
		}
	}

	// An unpooled (oversized) get must allocate the full buffer.
	allocs := testing.AllocsPerRun(1, func() {
		bb := getScratch(scratchMaxClass + 1)
		putScratch(bb) // dropped, not pooled
	})
	if allocs <= 0 {
		t.Errorf("oversized get allocs = %v, want > 0", allocs)
	}
}

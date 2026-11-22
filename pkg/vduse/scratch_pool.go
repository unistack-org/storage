package vduse

import "sync"

// Scratch buffer pool for the slow gather/scatter path in execIO.
//
// The slow path allocates one contiguous buffer to coalesce a segment
// chain before a single backend ReadAt/WriteAt. These buffers are
// short-lived (one request) and sized to the request, so pooling them
// by size class (powers of two, 64 KiB .. 4 MiB) avoids a fresh
// allocation per request. A request larger than the largest class falls
// back to a plain make and is not pooled.
//
// The read-ahead window in execRead is deliberately NOT pooled: its tail
// is cached in the per-queue readAhead tracker (ra.keep) and outlives the
// call, so returning it to a pool would alias a live buffer.

const (
	scratchMinClass = 64 << 10 // 64 KiB
	scratchMaxClass = 4 << 20  // 4 MiB
)

var (
	scratchClasses []int
	scratchPools   []sync.Pool
)

func init() {
	for c := scratchMinClass; c <= scratchMaxClass; c <<= 1 {
		scratchClasses = append(scratchClasses, c)
		scratchPools = append(scratchPools, sync.Pool{
			New: func() interface{} {
				b := make([]byte, c)
				return &b
			},
		})
	}
}

// scratchClass returns the index of the smallest size class >= n, or -1
// when n exceeds the largest class.
func scratchClass(n int) int {
	if n <= 0 {
		return 0
	}
	for i, c := range scratchClasses {
		if n <= c {
			return i
		}
	}
	return -1
}

// getScratch returns a buffer of length n backed by a pooled size class,
// or a fresh make for n above the largest class.
func getScratch(n int) []byte {
	i := scratchClass(n)
	if i < 0 {
		return make([]byte, n)
	}
	b := *scratchPools[i].Get().(*[]byte)
	return b[:n]
}

// putScratch returns b to its size-class pool (chosen by cap). Buffers
// that were not pooled (cap above the largest class) are dropped.
func putScratch(b []byte) {
	i := scratchClass(cap(b))
	if i < 0 {
		return
	}
	scratchPools[i].Put(&b)
}

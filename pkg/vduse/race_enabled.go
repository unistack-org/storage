//go:build race

package vduse

// raceEnabled is true when the race detector is on. Under -race,
// sync.Pool deliberately discards some pooled elements (to surface
// races that pool reuse would hide), so tests that assert pool reuse or
// allocation counts must be relaxed — see scratch_pool_test.go.
const raceEnabled = true

package client

// End-to-end test for the in-process direct call path (step 01,
// todos/claude-speedup/01-local-direct-osd.md): with SetLocalDirect
// installed, every client op runs the OSD's sdsnet server request path as a
// plain function call — no socket, no framing, no serving goroutine — and the
// data round-trips byte-for-byte. The load-bearing assertion is that no
// per-OSD pool ever dials a connection (Pool.Direct is set and Pool.Stats()
// stays 0/0), which is only true when the direct branch is taken.

import (
	"bytes"
	"context"
	"math/rand"
	"testing"
	"time"

	"github.com/unistack-org/storage/pkg/sdsnet"
)

func TestLocalDirectRoundTrip(t *testing.T) {
	c := newCluster(t, 3)
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Install the in-process call path for every local OSD before first use:
	// the same wiring cmd/unistord does behind -local-direct-call.
	c.cl.SetLocalDirect(func(osdID int32) *sdsnet.Direct {
		d := c.daems[osdID]
		if d == nil {
			return nil
		}
		srv := d.Server()
		if srv == nil {
			return nil
		}
		dd, err := srv.Direct("vol")
		if err != nil {
			return nil
		}
		return dd
	})

	const size = 64 << 20 // 64 MiB = 16 objects
	if _, err := c.cl.CreateVolume(ctx, "vm0", size, 0, 3, 0, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}
	defer v.Close()

	// 2000 4K chunks at random (distinct, 4K-aligned) offsets, each with a
	// pattern derived from its offset so a read-back compares exactly.
	const chunk = 4096
	rng := rand.New(rand.NewSource(1))
	offs := make([]uint64, 0, 2000)
	seen := make(map[uint64]bool)
	for len(offs) < 2000 {
		off := uint64(rng.Intn(int(size/chunk))) * chunk
		if seen[off] {
			continue
		}
		seen[off] = true
		offs = append(offs, off)
	}
	p := make([]byte, chunk)
	for _, off := range offs {
		fill(p, 0x5A, int(off))
		if _, err := v.WriteAt(ctx, p, off); err != nil {
			t.Fatalf("write at %d: %v", off, err)
		}
	}
	// Read back every chunk and compare byte-for-byte.
	for _, off := range offs {
		fill(p, 0x5A, int(off))
		got := make([]byte, chunk)
		if _, err := v.ReadAt(ctx, got, off); err != nil {
			t.Fatalf("read at %d: %v", off, err)
		}
		if !bytes.Equal(got, p) {
			t.Fatalf("data mismatch at %d", off)
		}
	}

	// Snapshot, then overwrite one chunk: the live read sees the new bytes,
	// and a chunk untouched since the snapshot still serves its old bytes
	// through the chain (exercises the direct read path on a snapshotted
	// volume, where the read batcher is also bypassed).
	if _, err := v.Snapshot(ctx); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	overOff := offs[0]
	chainOff := offs[1]
	oldChain := make([]byte, chunk)
	fill(oldChain, 0x5A, int(chainOff))
	newp := make([]byte, chunk)
	fill(newp, 0x7C, int(overOff))
	if _, err := v.WriteAt(ctx, newp, overOff); err != nil {
		t.Fatalf("overwrite at %d: %v", overOff, err)
	}
	live := make([]byte, chunk)
	if _, err := v.ReadAt(ctx, live, overOff); err != nil {
		t.Fatalf("live read at %d: %v", overOff, err)
	}
	if !bytes.Equal(live, newp) {
		t.Fatalf("live read at %d != newest data", overOff)
	}
	chain := make([]byte, chunk)
	if _, err := v.ReadAt(ctx, chain, chainOff); err != nil {
		t.Fatalf("chain read at %d: %v", chainOff, err)
	}
	if !bytes.Equal(chain, oldChain) {
		t.Fatalf("chain read at %d != pre-snapshot data", chainOff)
	}

	// No per-OSD pool may have dialed a connection: the direct branch never
	// calls Pool.Get, so opened stays 0 (Stats reports 0 idle / 0 in-use) and
	// Direct is set on every local pool.
	c.cl.poolsMu.Lock()
	defer c.cl.poolsMu.Unlock()
	if len(c.cl.pools) == 0 {
		t.Fatalf("no pools created; direct path was not exercised")
	}
	for id, pp := range c.cl.pools {
		if pp.Direct == nil {
			t.Fatalf("osd %d: pool.Direct is nil; direct path not installed", id)
		}
		idle, inUse := pp.Stats()
		if idle != 0 || inUse != 0 {
			t.Fatalf("osd %d: pool opened %d connections (idle=%d inUse=%d), want 0/0", id, idle+inUse, idle, inUse)
		}
	}
}

package client

import (
	"bytes"
	"context"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// parallelWrites fires n distinct 4K chunk writes concurrently so the
// per-OSD write collectors see them in the same window.
func parallelWrites(ctx context.Context, t testing.TB, v *Volume, offsets []uint64, size int) {
	t.Helper()
	errs := make([]error, len(offsets))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 64)
	for i, off := range offsets {
		wg.Add(1)
		go func(i int, off uint64) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			p := make([]byte, size)
			fill(p, byte(i), i)
			n, err := v.WriteAt(ctx, p, off)
			if err == nil && n != size {
				err = context.DeadlineExceeded
			}
			errs[i] = err
		}(i, off)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
}

func TestVolumeBatchWritesCoalesce(t *testing.T) {
	batchEnabled = true
	c := newCluster(t, 3)
	c.cl.SetWriteBatch(true)
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const size = 128 << 20
	if _, err := c.cl.CreateVolume(ctx, "vm0", size, 0, 3, 0, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}
	defer v.Close()

	d0, s0 := WriteBatchStats()

	// Fire 1024 concurrent 4K writes: each write fans out to 3
	// replicas, so each write collector sees ~341 slots and must form
	// windows of up to 64. Dispatches must be far fewer than slots.
	const chunks = 1024
	offsets := make([]uint64, chunks)
	for i := range offsets {
		offsets[i] = uint64(i) * 4096
	}
	parallelWrites(ctx, t, v, offsets, 4096)

	d1, s1 := WriteBatchStats()
	dd, ds := d1-d0, s1-s0
	t.Logf("write batch: %d dispatches for %d slots (avg %.1f)", dd, ds, float64(ds)/float64(max1(dd)))
	// Each write goes to 3 replicas, so total slots ≈ chunks*3.
	// At least chunks slots must have gone through the batcher.
	if ds < chunks {
		t.Fatalf("expected most writes to go through the batcher, slots=%d chunks=%d", ds, chunks)
	}
	// 1.5, not 2: on a loaded 8-core box the 15µs window gathers
	// 1.7–1.9 slots per dispatch; the bound still catches "no batching
	// at all" (todos/claude-speedup/12-review2-fixes.md §12e).
	if float64(ds)/float64(max1(dd)) < 1.5 {
		t.Fatalf("windows too shallow: %d slots over %d dispatches", ds, dd)
	}

	// Verify data integrity.
	got := parallelReads(ctx, t, v, offsets, 4096)
	payload := make([]byte, 4096)
	for i, p := range got {
		fill(payload, byte(i), i)
		if !bytes.Equal(p, payload) {
			t.Fatalf("chunk %d: data mismatch", i)
		}
	}
}

func TestVolumeBatchWriteZeroes(t *testing.T) {
	batchEnabled = true
	c := newCluster(t, 3)
	c.cl.SetWriteBatch(true)
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const size = 128 << 20
	// minSize=3: the write quorum equals the replica count, so no
	// straggler replica write outlives WriteAt. With the default quorum
	// (2 of 3) a straggler of the pattern write can land after the
	// discard on another connection and bring the old bytes back
	// (todos/claude-speedup/12-review2-fixes.md §12d).
	if _, err := c.cl.CreateVolume(ctx, "vm0", size, 0, 3, 3, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}
	defer v.Close()

	// Write a pattern first so the zeroing is observable.
	const chunks = 256
	payload := make([]byte, 4096)
	for i := 0; i < chunks; i++ {
		fill(payload, byte(i), i)
		if _, err := v.WriteAt(ctx, payload, uint64(i)*4096); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	d0, s0 := WriteBatchStats()
	// Zero the first 1 MiB (256 chunks) through the batcher.
	if err := v.WriteZeroes(ctx, 0, uint64(chunks)*4096, true); err != nil {
		t.Fatalf("WriteZeroes: %v", err)
	}
	d1, s1 := WriteBatchStats()
	dd, ds := d1-d0, s1-s0
	t.Logf("write zeroes batch: %d dispatches for %d slots (avg %.1f)", dd, ds, float64(ds)/float64(max1(dd)))

	// Verify the zeroed range reads as zeros.
	offsets := make([]uint64, chunks)
	for i := range offsets {
		offsets[i] = uint64(i) * 4096
	}
	got := parallelReads(ctx, t, v, offsets, 4096)
	for i, p := range got {
		for j, b := range p {
			if b != 0 {
				t.Fatalf("chunk %d byte %d: expected 0, got %02x", i, j, b)
			}
		}
	}
}

func TestVolumeBatchWriteDisabledParity(t *testing.T) {
	batchEnabled = false
	defer func() { batchEnabled = true }()
	c := newCluster(t, 3)
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const size = 128 << 20
	if _, err := c.cl.CreateVolume(ctx, "vm0", size, 0, 3, 0, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}
	defer v.Close()

	payload := make([]byte, 4096)
	fill(payload, 0x5A, 7)
	if _, err := v.WriteAt(ctx, payload, 3<<20); err != nil {
		t.Fatalf("write: %v", err)
	}
	d0, s0 := WriteBatchStats()
	p := make([]byte, 4096)
	n, err := v.ReadAt(ctx, p, 3<<20)
	if err != nil || n != 4096 || !bytes.Equal(p, payload) {
		t.Fatalf("read with batching off: n=%d err=%v", n, err)
	}
	if d1, s1 := WriteBatchStats(); d1 != d0 || s1 != s0 {
		t.Fatalf("write batcher ran with batchEnabled=false: (%d,%d) -> (%d,%d)", d0, s0, d1, s1)
	}
}

// TestVolumeBatchWriteFlagOff: the write batcher ships behind its own
// flag (Cluster.SetWriteBatch, default off), independent of the read
// batcher's SDS_CLIENT_BATCH. With batchEnabled=true but SetWriteBatch
// never called, writes must go through the single-op path and the
// batcher's counters must not grow.
func TestVolumeBatchWriteFlagOff(t *testing.T) {
	batchEnabled = true
	c := newCluster(t, 3)
	// NOTE: do NOT call c.cl.SetWriteBatch(true) — the write batcher
	// must stay off by default.
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const size = 128 << 20
	if _, err := c.cl.CreateVolume(ctx, "vm0", size, 0, 3, 0, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}
	defer v.Close()

	d0, s0 := WriteBatchStats()
	payload := make([]byte, 4096)
	fill(payload, 0x5A, 7)
	if _, err := v.WriteAt(ctx, payload, 3<<20); err != nil {
		t.Fatalf("write: %v", err)
	}
	d1, s1 := WriteBatchStats()
	if d1 != d0 || s1 != s0 {
		t.Fatalf("write batcher ran with SetWriteBatch not called: (%d,%d) -> (%d,%d)", d0, s0, d1, s1)
	}

	// Verify the write landed via the single-op path.
	p := make([]byte, 4096)
	n, err := v.ReadAt(ctx, p, 3<<20)
	if err != nil || n != 4096 || !bytes.Equal(p, payload) {
		t.Fatalf("read with write batcher off: n=%d err=%v", n, err)
	}
}

// TestVolumeBatchWriteCloseIntegrity: close the volume while writes are
// in flight. Every write must be applied exactly once with the correct
// content — a payload must never be sent after its buffer is recycled,
// and a write must never be applied by both the batcher and the
// single-op path.
func TestVolumeBatchWriteCloseIntegrity(t *testing.T) {
	batchEnabled = true
	c := newCluster(t, 3)
	c.cl.SetWriteBatch(true)
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const size = 128 << 20
	if _, err := c.cl.CreateVolume(ctx, "vm0", size, 0, 3, 0, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}

	// N goroutines write known patterns to distinct 4K chunks in a tight
	// loop, so pooled buffers are constantly recycled and there is always
	// a write in flight when Close happens. Each writer owns a distinct
	// range of chunks so the expected content is unambiguous.
	const writers = 64
	const chunksPerWriter = 16
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			p := make([]byte, 4096)
			for {
				select {
				case <-stop:
					return
				default:
				}
				for k := 0; k < chunksPerWriter; k++ {
					off := uint64(w*chunksPerWriter+k) * 4096
					fill(p, byte(w), int(off))
					_, _ = v.WriteAt(ctx, p, off)
				}
			}
		}(w)
	}
	time.Sleep(50 * time.Millisecond)
	_ = v.Close()
	close(stop)
	waitDone := make(chan struct{})
	go func() { wg.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
	case <-time.After(10 * time.Second):
		t.Fatalf("writer parked after Close")
	}

	// Reopen and verify each chunk is either all zeros or exactly the
	// pattern of the writer that owns it. A write that was in flight at
	// Close() is legitimately dropped (its slot is abandoned and not
	// retried), so its chunk reads back as zeros — that is not a
	// failure. Any OTHER content means a recycled/foreign buffer reached
	// the replica: the payload-ownership bug this test guards against.
	// (Offsets are multiples of 4096, so fill(p, byte(w), off) is
	// byte(w)+byte(i) — a pattern unique to writer w.)
	v2, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer v2.Close()
	for w := 0; w < writers; w++ {
		for k := 0; k < chunksPerWriter; k++ {
			off := uint64(w*chunksPerWriter+k) * 4096
			p := make([]byte, 4096)
			n, err := v2.ReadAt(ctx, p, off)
			if err != nil || n != 4096 {
				t.Fatalf("read off=%d: n=%d err=%v", off, n, err)
			}
			allZero := true
			for _, b := range p {
				if b != 0 {
					allZero = false
					break
				}
			}
			if allZero {
				continue // write dropped at close: legitimate
			}
			for i, b := range p {
				if b != byte(w)+byte(i) {
					t.Fatalf("off=%d (writer %d chunk %d): foreign data after close; byte %d = %d, want %d", off, w, k, i, b, byte(w)+byte(i))
				}
			}
		}
	}
}

// TestVolumeBatchWriteSameChunk: concurrent writes to different offsets
// within the same 4 MiB object (same oid, different inObj) must all
// land correctly on every replica.
func TestVolumeBatchWriteSameChunk(t *testing.T) {
	batchEnabled = true
	c := newCluster(t, 3)
	c.cl.SetWriteBatch(true)
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const size = 128 << 20
	if _, err := c.cl.CreateVolume(ctx, "vm0", size, 0, 3, 0, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}
	defer v.Close()

	// 1024 concurrent 4K writes, all within the first 4 MiB object
	// (offsets 0..4MiB-1), so they share one oid with distinct inObj.
	const chunks = 1024
	offsets := make([]uint64, chunks)
	for i := range offsets {
		offsets[i] = uint64(i) * 4096
	}
	parallelWrites(ctx, t, v, offsets, 4096)

	// Verify every chunk on the read path.
	got := parallelReads(ctx, t, v, offsets, 4096)
	payload := make([]byte, 4096)
	for i, p := range got {
		fill(payload, byte(i), i)
		if !bytes.Equal(p, payload) {
			t.Fatalf("chunk %d (off=%d): data mismatch in same-object write", i, offsets[i])
		}
	}
}

// TestVolumeBatchWriteQuorumW2: with a 3-replica volume (W=2), one
// replica failing mid-write must not fail the write — the quorum of two
// surviving replicas commits it, and the data must be present on both.
func TestVolumeBatchWriteQuorumW2(t *testing.T) {
	batchEnabled = true
	c := newCluster(t, 3)
	c.cl.SetWriteBatch(true)
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const size = 128 << 20
	if _, err := c.cl.CreateVolume(ctx, "vm0", size, 0, 3, 0, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}
	defer v.Close()

	// Kill OSD 1 and drop its pool so writes to that replica get a
	// clean transport error (connection refused). The 2/3 quorum must
	// still commit.
	c.daems[1].Close()
	c.cl.poolsMu.Lock()
	if pp, ok := c.cl.pools[1]; ok {
		pp.Close()
		delete(c.cl.pools, 1)
	}
	c.cl.poolsMu.Unlock()

	// Write a known pattern; the quorum (2 of 3) must commit it.
	const chunks = 64
	offsets := make([]uint64, chunks)
	for i := range offsets {
		offsets[i] = uint64(i) * 4096
	}
	parallelWrites(ctx, t, v, offsets, 4096)

	// Verify the data reads back correctly (the read path falls through
	// to a surviving replica).
	got := parallelReads(ctx, t, v, offsets, 4096)
	payload := make([]byte, 4096)
	for i, p := range got {
		fill(payload, byte(i), i)
		if !bytes.Equal(p, payload) {
			t.Fatalf("chunk %d: data mismatch after replica failure", i)
		}
	}
}

func TestVolumeBatchWriteCloseUnblocks(t *testing.T) {
	batchEnabled = true
	c := newCluster(t, 3)
	c.cl.SetWriteBatch(true)
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const size = 128 << 20
	if _, err := c.cl.CreateVolume(ctx, "vm0", size, 0, 3, 0, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}

	// Close while writes are in flight: every writer must return (no
	// parked goroutine), with success or an error — not a hang.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p := make([]byte, 4096)
			fill(p, byte(i), i)
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _ = v.WriteAt(ctx, p, uint64(i)*4096)
				runtime.Gosched()
			}
		}(i)
	}
	time.Sleep(50 * time.Millisecond)
	done := make(chan struct{})
	go func() {
		_ = v.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("Close hung with writes in flight")
	}
	close(stop)
	waitDone := make(chan struct{})
	go func() { wg.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
	case <-time.After(10 * time.Second):
		t.Fatalf("writer parked after Close")
	}
}

// TestVolumeBatchWriteCloseUnsentWindow verifies that closing a volume with a
// filled-but-unsent write window completes all in-flight writes successfully
// via the single-op fallback, without marking the (healthy) OSDs as failed.
// Before the fix, the collector posted a transport error (ErrClosed) to the
// claimed-but-unsent slots, which made batchWrite report the write as handled
// with an error, so the caller saw a failure instead of a successful single-op.
//
// The test uses a SINGLE-replica volume: with multiple replicas a single
// replica's unsent-window failure is masked by quorum (the other replicas
// still ack, so WriteAt succeeds and the failure is invisible), and a later
// noteSuccess clears the failure clock. With one replica the unsent write is
// the only write, so its failure (pre-fix) is not masked and WriteAt returns
// an error — making the test red. Post-fix the unsent slot falls back to the
// single-op path and succeeds, so the test is green.
//
// The test widens batchWindowDelay so the window is still in-formation (not
// yet dispatched) at close time, guaranteeing the unsent path is exercised.
func TestVolumeBatchWriteCloseUnsentWindow(t *testing.T) {
	batchEnabled = true
	c := newCluster(t, 1)
	c.cl.SetWriteBatch(true)
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const size = 1 << 30
	if _, err := c.cl.CreateVolume(ctx, "vm0", size, 0, 1, 0, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}

	// Widen the coalescing window so it is still in-formation (not yet
	// dispatched) when Close fires. Restore the production value after.
	oldDelay := batchWindowDelay
	batchWindowDelay = 100 * time.Millisecond
	defer func() { batchWindowDelay = oldDelay }()

	// A handful of writers in a tight loop so a per-formation window is
	// non-empty when Close happens. Each writer owns a distinct range of
	// 4K chunks. The total write count (writers*chunks) must stay below
	// batchWindow (64): a full window is dispatched immediately, which
	// would leave the in-formation window empty at Close time and skip
	// the unsent path entirely. With <64 writes and the widened 100ms
	// delay, the window is still in-formation when Close fires at 20ms.
	// A write that is in flight at Close must complete successfully via
	// the single-op fallback (not fail with a transport error), so the
	// failed counter must stay 0.
	const writers = 8
	const chunks = 4
	const chunk = 4096
	var wg sync.WaitGroup
	var failed atomic.Int64
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < chunks; i++ {
				off := uint64(w*chunks+i) * chunk
				p := make([]byte, chunk)
				fill(p, byte(w), w)
				if _, err := v.WriteAt(ctx, p, off); err != nil {
					failed.Add(1)
					return
				}
			}
		}(w)
	}

	// Let the writers build up in-formation windows, then close the volume.
	time.Sleep(20 * time.Millisecond)
	if err := v.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()

	if n := failed.Load(); n > 0 {
		t.Fatalf("%d writes failed on close; expected all to succeed via single-op", n)
	}

	// The healthy OSDs must not have been marked as failed by the close.
	c.cl.failMu.Lock()
	failedOSDs := len(c.cl.failures)
	c.cl.failMu.Unlock()
	if failedOSDs != 0 {
		t.Fatalf("%d OSDs marked failed after close; expected 0", failedOSDs)
	}
}

// TestVolumeBatchWriteStuckReplicaFailsOver: a batched write window
// against a replica that never answers must fail over to the next
// replica after writeBatchTimeout, not hold every slot of the window
// for the transport's 30s opTimeout.
func TestVolumeBatchWriteStuckReplicaFailsOver(t *testing.T) {
	batchEnabled = true
	prev := writeBatchTimeout
	writeBatchTimeout = 200 * time.Millisecond
	defer func() { writeBatchTimeout = prev }()

	c := newCluster(t, 3)
	c.cl.SetWriteBatch(true)
	// Cap the per-OSD pool so a stuck replica cannot exhaust all 64
	// connections: with the default limit every conn in the pool ends up
	// parked in silentConn.Read holding the caller's 60s deadline, and
	// the batch workers + straggler replicaWrites block at Pool.Get
	// forever, hanging Volume.Close. A small limit forces the pool to
	// recycle conns quickly so the 200ms writeBatchTimeout can fire.
	c.cl.SetPoolLimit(4)
	var stall atomic.Bool
	addrs := map[int32]string{}
	for i, d := range c.daems {
		addrs[int32(i)] = d.Addr()
	}
	c.cl.SetLocalDial(func(id int32) (net.Conn, error) {
		nc, err := net.Dial("tcp", addrs[id])
		if err != nil || id != 0 {
			return nc, err
		}
		return &silentConn{Conn: nc, stall: &stall}, nil
	})
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if _, err := c.cl.CreateVolume(ctx, "vm0", 128<<20, 0, 3, 0, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}

	const chunks = 256
	payload := make([]byte, 4096)
	for i := 0; i < chunks; i++ {
		fill(payload, byte(i), i)
		if _, err := v.WriteAt(ctx, payload, uint64(i)*4096); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := v.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	stall.Store(true)

	offsets := make([]uint64, chunks)
	for i := range offsets {
		offsets[i] = uint64(i) * 4096
	}
	start := time.Now()
	parallelWrites(ctx, t, v, offsets, 4096)
	took := time.Since(start)
	t.Logf("%d writes with a silent stuck replica: %v", chunks, took)
	if took > 10*time.Second {
		t.Fatalf("writes took %v: windows waited on the stuck replica instead of failing over", took)
	}

	// Verify data integrity after failover.
	rstart := time.Now()
	got := parallelReads(ctx, t, v, offsets, 4096)
	t.Logf("verify reads: %v", time.Since(rstart))
	for i, p := range got {
		fill(payload, byte(i), i)
		if !bytes.Equal(p, payload) {
			t.Fatalf("chunk %d: data mismatch after failover", i)
		}
	}

	cstart := time.Now()
	if err := v.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	t.Logf("volume close: %v", time.Since(cstart))
}

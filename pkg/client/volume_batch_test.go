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

// parallelReads fires n distinct 4K chunk reads concurrently so the
// per-OSD collectors see them in the same window.
func parallelReads(ctx context.Context, t testing.TB, v *Volume, offsets []uint64, size int) [][]byte {
	t.Helper()
	out := make([][]byte, len(offsets))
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
			n, err := v.ReadAt(ctx, p, off)
			if err == nil && n != size {
				err = context.DeadlineExceeded
			}
			out[i], errs[i] = p, err
		}(i, off)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
	}
	return out
}

func max1(n int64) int64 {
	if n < 1 {
		return 1
	}
	return n
}

func TestVolumeBatchReadsCoalesce(t *testing.T) {
	batchEnabled = true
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

	// Write a distinctive pattern into the first 4 MiB (1024 chunks).
	const chunks = 1024
	payload := make([]byte, 4096)
	for i := 0; i < chunks; i++ {
		fill(payload, byte(i), i)
		if _, err := v.WriteAt(ctx, payload, uint64(i)*4096); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	d0, s0 := BatchStats()

	// Fire all 1024 reads concurrently: they spread over 3 OSDs, so
	// each collector sees hundreds of slots and must form windows of
	// up to 64. Dispatches must be far fewer than slots.
	offsets := make([]uint64, chunks)
	for i := range offsets {
		offsets[i] = uint64(i) * 4096
	}
	got := parallelReads(ctx, t, v, offsets, 4096)
	for i, p := range got {
		fill(payload, byte(i), i)
		if !bytes.Equal(p, payload) {
			t.Fatalf("chunk %d: data mismatch", i)
		}
	}

	d1, s1 := BatchStats()
	dd, ds := d1-d0, s1-s0
	t.Logf("batch: %d dispatches for %d slots (avg %.1f)", dd, ds, float64(ds)/float64(max1(dd)))
	if ds < chunks/2 {
		t.Fatalf("expected most reads to go through the batcher, slots=%d chunks=%d", ds, chunks)
	}
	// With batchWorkers=8 the pipeline is deeper: windows are dispatched
	// faster, so the collector has fewer slots to coalesce before a
	// window leaves. The threshold is lower than the old 2-worker value
	// of 4, but still well above 1 (no batching).
	if float64(ds)/float64(max1(dd)) < 2 {
		t.Fatalf("windows too shallow: %d slots over %d dispatches", ds, dd)
	}
}

func TestVolumeBatchThinZeros(t *testing.T) {
	batchEnabled = true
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

	// 256 concurrent thin reads of never-written chunks: every replica
	// reports NotFound per slot, the fallthrough must walk all replicas
	// and land on authoritative zeros — never a transport error.
	offsets := make([]uint64, 256)
	for i := range offsets {
		offsets[i] = uint64(i) * 4096
	}
	for round := 0; round < 3; round++ {
		got := parallelReads(ctx, t, v, offsets, 4096)
		for i, p := range got {
			for j, b := range p {
				if b != 0 {
					t.Fatalf("round %d chunk %d byte %d: %02x", round, i, j, b)
				}
			}
		}
	}
}

func TestVolumeBatchWriteReadIntegrity(t *testing.T) {
	batchEnabled = true
	c := newCluster(t, 3)
	c.publishMap(1)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	const size = 256 << 20
	if _, err := c.cl.CreateVolume(ctx, "vm0", size, 0, 3, 0, 64, "data"); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v, err := c.cl.OpenVolume(ctx, "vm0")
	if err != nil {
		t.Fatalf("OpenVolume: %v", err)
	}
	defer v.Close()

	// Interleave writes and concurrent batched reads over the same
	// region, then verify the final state chunk-by-chunk.
	const chunks = 2048
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			payload := make([]byte, 4096)
			for i := w; i < chunks; i += 4 {
				fill(payload, byte(i), i)
				if _, err := v.WriteAt(ctx, payload, uint64(i)*4096); err != nil {
					t.Errorf("write %d: %v", i, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	offsets := make([]uint64, chunks)
	for i := range offsets {
		offsets[i] = uint64(i) * 4096
	}
	got := parallelReads(ctx, t, v, offsets, 4096)
	payload := make([]byte, 4096)
	for i, p := range got {
		fill(payload, byte(i), i)
		if !bytes.Equal(p, payload) {
			t.Fatalf("chunk %d: final state mismatch", i)
		}
	}
}

func TestVolumeBatchDisabledParity(t *testing.T) {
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
	d0, _ := BatchStats()
	p := make([]byte, 4096)
	n, err := v.ReadAt(ctx, p, 3<<20)
	if err != nil || n != 4096 || !bytes.Equal(p, payload) {
		t.Fatalf("read with batching off: n=%d err=%v", n, err)
	}
	if d1, _ := BatchStats(); d1 != d0 {
		t.Fatalf("batcher ran with batchEnabled=false: %d -> %d", d0, d1)
	}
}

func TestVolumeBatchCloseUnblocks(t *testing.T) {
	batchEnabled = true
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

	// Close while reads are in flight: every reader must return (no
	// parked goroutine), with data, zeros, or an error — not a hang.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p := make([]byte, 4096)
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _ = v.ReadAt(ctx, p, uint64(i)*4096)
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
		t.Fatalf("Close hung with reads in flight")
	}
	close(stop)
	waitDone := make(chan struct{})
	go func() { wg.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
	case <-time.After(10 * time.Second):
		t.Fatalf("reader parked after Close")
	}
}

// silentConn forwards to a real OSD connection until stalled; then it
// swallows every request reply, so the client sees an OSD that accepted
// the request and never answers (a read stuck on the device) until its
// deadline fires. The handshake (the connection's first write) is left
// alone: a stuck device read wedges one request, not new connections.
type silentConn struct {
	net.Conn
	stall  *atomic.Bool
	writes atomic.Int32
}

func (c *silentConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

func (c *silentConn) Read(p []byte) (int, error) {
	for {
		n, err := c.Conn.Read(p)
		if err != nil || !c.stall.Load() || c.writes.Load() < 2 {
			return n, err
		}
	}
}

// TestVolumeBatchStuckReplicaFailsOver: a batched window against a
// replica that never answers must fail over to the next replica after
// batchReadTimeout, not hold every slot of the window for the
// transport's 30s opTimeout.
func TestVolumeBatchStuckReplicaFailsOver(t *testing.T) {
	batchEnabled = true
	prev := batchReadTimeout
	batchReadTimeout = 200 * time.Millisecond
	defer func() { batchReadTimeout = prev }()

	c := newCluster(t, 3)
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
	// Prefer the soon-to-be-stuck OSD for every read.
	c.cl.SetLocalOSDs([]int32{0})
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
	defer v.Close()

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
	got := parallelReads(ctx, t, v, offsets, 4096)
	took := time.Since(start)
	for i, p := range got {
		fill(payload, byte(i), i)
		if !bytes.Equal(p, payload) {
			t.Fatalf("chunk %d: data mismatch", i)
		}
	}
	t.Logf("%d reads with a silent preferred replica: %v", chunks, took)
	if took > 10*time.Second {
		t.Fatalf("reads took %v: windows waited on the stuck replica instead of failing over", took)
	}
}

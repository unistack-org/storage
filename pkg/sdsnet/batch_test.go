package sdsnet

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"net"
	"sync"
	"testing"
	"time"
)

func TestBatchRoundTrip(t *testing.T) {
	be := newMemBackend(1 << 20)
	addr, shutdown := startServer(t, be)
	defer shutdown()

	cc, err := Dial(addr, "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx := context.Background()

	// A write batch: 16 objects, 512 B each, distinct patterns.
	const n = 16
	reqs := make([]BatchReq, n)
	payloads := make([][]byte, n)
	for i := 0; i < n; i++ {
		payloads[i] = make([]byte, 512)
		payloads[i][0] = byte(i)
		payloads[i][511] = byte(i * 7)
		reqs[i] = BatchReq{Op: OpWrite, OID: uint64(100 + i), Offset: 0, Payload: payloads[i]}
	}
	results := make([]BatchResult, n)
	if err := cc.Batch(ctx, reqs, results); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	for i, r := range results {
		if r.Status != StatusOK || r.Err != nil {
			t.Fatalf("write sub-op %d: %+v", i, r)
		}
	}

	// A read batch against the same objects.
	reqs = make([]BatchReq, n)
	bufs := make([][]byte, n)
	for i := 0; i < n; i++ {
		bufs[i] = make([]byte, 512)
		reqs[i] = BatchReq{Op: OpRead, OID: uint64(100 + i), Offset: 0, P: bufs[i]}
	}
	results = make([]BatchResult, n)
	if err := cc.Batch(ctx, reqs, results); err != nil {
		t.Fatalf("read batch: %v", err)
	}
	for i, r := range results {
		if r.Status != StatusOK || r.Err != nil {
			t.Fatalf("read sub-op %d: %+v", i, r)
		}
		if r.Value != 512 {
			t.Fatalf("read sub-op %d: value %d", i, r.Value)
		}
		if !bytes.Equal(bufs[i], payloads[i]) {
			t.Fatalf("read sub-op %d: data mismatch", i)
		}
	}

	// Mixed batch: stat, statinfo, write_zeroes, trim, sync, ping-less ops.
	reqs = []BatchReq{
		{Op: OpStat, OID: 100},
		{Op: OpStatInfo, OID: 101},
		{Op: OpWriteZeroes, OID: 102, Offset: 0, Len: 4096},
		{Op: OpTrim, OID: 103, Offset: 0, Len: 4096},
		{Op: OpSync},
		{Op: OpRemove, OID: 104},
	}
	results = make([]BatchResult, len(reqs))
	if err := cc.Batch(ctx, reqs, results); err != nil {
		t.Fatalf("mixed batch: %v", err)
	}
	if results[0].Status != StatusOK || results[0].Value == 0 {
		t.Fatalf("stat: %+v", results[0])
	}
	if results[1].Status != StatusOK {
		t.Fatalf("statinfo: %+v", results[1])
	}
	for i := 2; i < len(results); i++ {
		if results[i].Status != StatusOK {
			t.Fatalf("mixed sub-op %d: %+v", i, results[i])
		}
	}

	// The connection must still serve single ops (seq stayed in sync).
	if err := cc.Ping(ctx); err != nil {
		t.Fatalf("ping after batch: %v", err)
	}
	if err := cc.Write(ctx, 200, 0, []byte("hello"), false); err != nil {
		t.Fatalf("write after batch: %v", err)
	}
}

// strictReadBackend surfaces missing objects as fs.ErrNotExist (the
// real store's thin-provisioning behaviour) instead of the memBackend's
// read-zeroes default, so per-slot StatusNotFound can be exercised.
type strictReadBackend struct{ *memBackend }

func (b *strictReadBackend) ReadAt(ctx context.Context, oid, off uint64, p []byte) (int, error) {
	b.mu.Lock()
	live := b.live[oid]
	b.mu.Unlock()
	if !live {
		return 0, fs.ErrNotExist
	}
	return b.memBackend.ReadAt(ctx, oid, off, p)
}

func TestBatchPerOpStatus(t *testing.T) {
	be := &strictReadBackend{memBackend: newMemBackend(1 << 20)}
	addr, shutdown := startServer(t, be)
	defer shutdown()

	cc, err := Dial(addr, "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx := context.Background()

	// Object 1 exists, object 2 never written: a read of a missing
	// object must fail per-slot (StatusNotFound) while its neighbours
	// succeed, and the stream must stay usable.
	if err := cc.Write(ctx, 1, 0, []byte("data"), false); err != nil {
		t.Fatal(err)
	}
	b1 := make([]byte, 4)
	b2 := make([]byte, 4)
	reqs := []BatchReq{
		{Op: OpRead, OID: 1, P: b1},
		{Op: OpRead, OID: 2, P: b2},
		{Op: OpRead, OID: 1, P: b1},
	}
	results := make([]BatchResult, len(reqs))
	if err := cc.Batch(ctx, reqs, results); err != nil {
		t.Fatalf("batch: %v", err)
	}
	if results[0].Status != StatusOK || string(b1) != "data" {
		t.Fatalf("slot 0: %+v", results[0])
	}
	if results[1].Status != StatusNotFound {
		t.Fatalf("slot 1: want NotFound, got %+v", results[1])
	}
	var re *Error
	if !errors.As(results[1].Err, &re) || re.Status != StatusNotFound {
		t.Fatalf("slot 1 err: %v", results[1].Err)
	}
	if results[2].Status != StatusOK {
		t.Fatalf("slot 2: %+v", results[2])
	}
	if err := cc.Ping(ctx); err != nil {
		t.Fatalf("ping after partial failure: %v", err)
	}
}

func TestBatchLimits(t *testing.T) {
	be := newMemBackend(1 << 20)
	addr, shutdown := startServer(t, be)
	defer shutdown()

	cc, err := Dial(addr, "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx := context.Background()

	tooMany := make([]BatchReq, MaxBatchOps+1)
	res := make([]BatchResult, MaxBatchOps+1)
	if err := cc.Batch(ctx, tooMany, res); !errors.Is(err, ErrProtocol) {
		t.Fatalf("over-count batch: want ErrProtocol, got %v", err)
	}
	if cc.Dead() {
		t.Fatal("over-count batch is a pre-flight check: the conn must stay usable")
	}
	// Single ops must still work on it.
	if err := cc.Ping(ctx); err != nil {
		t.Fatalf("ping after over-count batch: %v", err)
	}
}

func TestBatchEmptyAndBadOp(t *testing.T) {
	cc := &Conn{c: &net.TCPConn{}} // never used: Batch must fail pre-flight
	if err := cc.Batch(context.Background(), nil, nil); !errors.Is(err, ErrProtocol) {
		t.Fatalf("empty batch: %v", err)
	}
	if err := cc.Batch(context.Background(), []BatchReq{{Op: OpPing}}, make([]BatchResult, 1)); !errors.Is(err, ErrProtocol) {
		t.Fatalf("ping in batch: %v", err)
	}
	if err := cc.Batch(context.Background(), []BatchReq{{Op: OpBatch}}, make([]BatchResult, 1)); !errors.Is(err, ErrProtocol) {
		t.Fatalf("nested batch: %v", err)
	}
	if cc.Dead() {
		t.Fatal("pre-flight validation must not mark the conn dead")
	}
}

// TestBatchNotSupportedFallback simulates an old (pre-batch) server:
// its handshake reply advertises no batch support (Value=0). The client
// must refuse to send batch frames (ErrBatchNotSupported) on an intact
// connection and keep serving single ops.
func TestBatchNotSupportedFallback(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		// Handshake: consume magic frame, reply OK with Value=0 (no
		// batch support — exactly what a pre-batch server sends).
		var fixed [16]byte
		if _, err := io.ReadFull(c, fixed[:]); err != nil {
			return
		}
		f, err := DecodeHandshakeFixed(fixed[:])
		if err != nil || !f.HasMagic {
			return
		}
		name := make([]byte, f.NameLen)
		if f.NameLen > 0 {
			if _, err := io.ReadFull(c, name); err != nil {
				return
			}
		}
		var rep [RespHeaderSize]byte
		(&RespHeader{Status: StatusOK}).Encode(rep[:])
		if _, err := c.Write(rep[:]); err != nil {
			return
		}
		// Old-server loop: ordinary ops only, answered OK.
		for {
			var rh [ReqHeaderSize]byte
			if _, err := io.ReadFull(c, rh[:]); err != nil {
				return
			}
			h, err := DecodeReqHeader(rh[:])
			if err != nil {
				return
			}
			var opReply [RespHeaderSize]byte
			(&RespHeader{Seq: h.Seq, Status: StatusOK}).Encode(opReply[:])
			if _, err := c.Write(opReply[:]); err != nil {
				return
			}
		}
	}()

	cc, err := Dial(ln.Addr().String(), "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx := context.Background()

	reqs := []BatchReq{{Op: OpRead, OID: 1, P: make([]byte, 4)}, {Op: OpRead, OID: 2, P: make([]byte, 4)}}
	results := make([]BatchResult, len(reqs))
	err = cc.Batch(ctx, reqs, results)
	if !errors.Is(err, ErrBatchNotSupported) {
		t.Fatalf("want ErrBatchNotSupported, got %v", err)
	}
	if cc.Dead() {
		t.Fatal("batch refusal must keep the connection")
	}
	// Single ops must keep working on the same conn (fallback path).
	if err := cc.Ping(ctx); err != nil {
		t.Fatalf("ping after fallback: %v", err)
	}
}

func TestBatchPoolConcurrent(t *testing.T) {
	be := newMemBackend(1 << 20)
	addr, shutdown := startServer(t, be)
	defer shutdown()

	pp := NewPool(addr, "vol0")
	pp.Limit = 8
	defer pp.Close()
	ctx := context.Background()

	const workers = 8
	const perWorker = 50
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			reqs := make([]BatchReq, 16)
			results := make([]BatchResult, 16)
			buf := make([]byte, 256)
			for round := 0; round < perWorker; round++ {
				for i := range reqs {
					oid := uint64(w*1000 + i)
					reqs[i] = BatchReq{Op: OpWrite, OID: oid, Payload: buf}
				}
				if err := pp.Batch(ctx, reqs, results); err != nil {
					errCh <- err
					return
				}
				for i := range reqs {
					reqs[i] = BatchReq{Op: OpRead, OID: uint64(w*1000 + i), P: make([]byte, 256)}
				}
				if err := pp.Batch(ctx, reqs, results); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent batch: %v", err)
	}
}

// TestBatchLargeReads exercises batches whose replies exceed the
// server's 128 KiB write buffer, forcing bufio write-through.
func TestBatchLargeReads(t *testing.T) {
	be := newMemBackend(1 << 20)
	addr, shutdown := startServer(t, be)
	defer shutdown()

	cc, err := Dial(addr, "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx := context.Background()

	const n = 40
	payload := make([]byte, 8192)
	for i := range payload {
		payload[i] = byte(i)
	}
	reqs := make([]BatchReq, n)
	results := make([]BatchResult, n)
	for i := 0; i < n; i++ {
		reqs[i] = BatchReq{Op: OpWrite, OID: uint64(500 + i), Payload: payload}
	}
	if err := cc.Batch(ctx, reqs, results); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	reqs = make([]BatchReq, n)
	bufs := make([][]byte, n)
	for i := 0; i < n; i++ {
		bufs[i] = make([]byte, 8192)
		reqs[i] = BatchReq{Op: OpRead, OID: uint64(500 + i), P: bufs[i]}
	}
	results = make([]BatchResult, n)
	if err := cc.Batch(ctx, reqs, results); err != nil {
		t.Fatalf("read batch: %v", err)
	}
	for i := range results {
		if results[i].Status != StatusOK || !bytes.Equal(bufs[i], payload) {
			t.Fatalf("sub-op %d: %+v", i, results[i])
		}
	}
}

// TestBatchServerDropsNestedBatch crafts (by hand, on the wire) a batch
// that nests another batch: the server must close the connection.
func TestBatchServerDropsNestedBatch(t *testing.T) {
	be := newMemBackend(1 << 20)
	addr, shutdown := startServer(t, be)
	defer shutdown()

	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := c.Write(EncodeHandshake("vol0")); err != nil {
		t.Fatal(err)
	}
	var rep [RespHeaderSize]byte
	if _, err := io.ReadFull(c, rep[:]); err != nil {
		t.Fatal(err)
	}

	// Outer batch with two sub-ops, the second being OpBatch itself.
	var outer [ReqHeaderSize]byte
	(&ReqHeader{Op: OpBatch, Seq: 7, Length: 2}).Encode(outer[:])
	var sub [ReqHeaderSize]byte
	(&ReqHeader{Op: OpPing, Seq: 0}).Encode(sub[:])
	nested := sub
	nested[1] = byte(OpBatch)
	if _, err := c.Write(outer[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(sub[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(nested[:]); err != nil {
		t.Fatal(err)
	}
	// The server must drop us: the first reply (ping OK) may arrive,
	// then the connection closes.
	n, err := c.Read(rep[:])
	if err == nil && n == RespHeaderSize {
		rh, derr := DecodeRespHeader(rep[:])
		if derr != nil || rh.Status != StatusOK {
			t.Fatalf("expected ping OK first, got %+v (%v)", rh, derr)
		}
	}
	if _, err := io.ReadFull(c, rep[:]); err == nil {
		t.Fatal("expected the server to close on a nested batch")
	}
}

// TestLazyFlushPipelining verifies the single-op loop's lazy flush:
// pipelined requests all get replies (the deferred flush must not
// strand one), and the batched path interleaves cleanly with them.
func TestLazyFlushPipelining(t *testing.T) {
	be := newMemBackend(1 << 20)
	addr, shutdown := startServer(t, be)
	defer shutdown()

	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write(EncodeHandshake("vol0")); err != nil {
		t.Fatal(err)
	}
	var rep [RespHeaderSize]byte
	if _, err := io.ReadFull(c, rep[:]); err != nil {
		t.Fatal(err)
	}

	// Send 64 pings back-to-back (one write syscall at most, given the
	// small frame size) and read 64 replies.
	const n = 64
	var buf bytes.Buffer
	for i := 1; i <= n; i++ {
		var h [ReqHeaderSize]byte
		(&ReqHeader{Op: OpPing, Seq: uint32(i)}).Encode(h[:])
		buf.Write(h[:])
	}
	if _, err := c.Write(buf.Bytes()); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= n; i++ {
		if _, err := io.ReadFull(c, rep[:]); err != nil {
			t.Fatalf("reply %d: %v", i, err)
		}
		rh, err := DecodeRespHeader(rep[:])
		if err != nil || rh.Status != StatusOK || rh.Seq != uint32(i) {
			t.Fatalf("reply %d: %+v (%v)", i, rh, err)
		}
	}
}

// delayReadBackend delays every ReadAt and records the peak number of
// concurrent reads, standing in for an O_DIRECT store whose reads hit
// the device.
type delayReadBackend struct {
	*memBackend
	delay     time.Duration
	mu        sync.Mutex
	cur, peak int
}

func (b *delayReadBackend) ReadAt(ctx context.Context, oid, off uint64, p []byte) (int, error) {
	b.mu.Lock()
	b.cur++
	if b.cur > b.peak {
		b.peak = b.cur
	}
	b.mu.Unlock()
	time.Sleep(b.delay)
	b.mu.Lock()
	b.cur--
	b.mu.Unlock()
	return b.memBackend.ReadAt(ctx, oid, off, p)
}

// TestBatchReadsRunConcurrently: a run of read sub-ops is executed in
// parallel (the batch costs ~one backend latency, not the sum), each
// into its own destination, with replies still in sub-op order.
func TestBatchReadsRunConcurrently(t *testing.T) {
	be := &delayReadBackend{memBackend: newMemBackend(1 << 20), delay: 20 * time.Millisecond}
	addr, shutdown := startServer(t, be)
	defer shutdown()
	cc, err := Dial(addr, "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx := context.Background()

	const n = 32
	for i := 0; i < n; i++ {
		p := bytes.Repeat([]byte{byte(i + 1)}, 4096)
		if err := cc.Write(ctx, uint64(300+i), 0, p, false); err != nil {
			t.Fatal(err)
		}
	}
	reqs := make([]BatchReq, n)
	bufs := make([][]byte, n)
	for i := range reqs {
		bufs[i] = make([]byte, 4096)
		reqs[i] = BatchReq{Op: OpRead, OID: uint64(300 + i), P: bufs[i]}
	}
	results := make([]BatchResult, n)
	start := time.Now()
	if err := cc.Batch(ctx, reqs, results); err != nil {
		t.Fatalf("batch: %v", err)
	}
	took := time.Since(start)
	for i, r := range results {
		if r.Status != StatusOK || r.Value != 4096 {
			t.Fatalf("sub-op %d: %+v", i, r)
		}
		if !bytes.Equal(bufs[i], bytes.Repeat([]byte{byte(i + 1)}, 4096)) {
			t.Fatalf("sub-op %d: data mismatch (destinations crossed)", i)
		}
	}
	// Serial execution would take n*delay = 640ms.
	if took > time.Duration(n)*be.delay/2 {
		t.Fatalf("batch of %d reads took %v: sub-reads were serialized", n, took)
	}
	if be.peak < 2 {
		t.Fatalf("peak concurrent backend reads = %d, want > 1", be.peak)
	}
	if err := cc.Ping(ctx); err != nil {
		t.Fatalf("ping after batch: %v", err)
	}
}

// slowOIDBackend delays ReadAt for one specific OID, standing in for a
// single stuck O_DIRECT read inside an otherwise fast batch.
type slowOIDBackend struct {
	*memBackend
	slowOID uint64
	delay   time.Duration
}

func (b *slowOIDBackend) ReadAt(ctx context.Context, oid, off uint64, p []byte) (int, error) {
	if oid == b.slowOID {
		time.Sleep(b.delay)
	}
	return b.memBackend.ReadAt(ctx, oid, off, p)
}

// TestBatchEachAnyOrder: with a server that advertises capBatchAnyOrder,
// a slow sub-op (OID 1, first in the batch) must NOT hold up the rest.
// The callback fires in completion order: the fast slots land well before
// the slow one, and the slow slot's reply is still correct.
func TestBatchEachAnyOrder(t *testing.T) {
	be := &slowOIDBackend{memBackend: newMemBackend(1 << 20), slowOID: 1, delay: 300 * time.Millisecond}
	addr, shutdown := startServer(t, be)
	defer shutdown()

	cc, err := Dial(addr, "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	if !cc.batchAnyOrder {
		t.Fatal("server did not advertise capBatchAnyOrder")
	}
	ctx := context.Background()

	const n = 8
	for i := 0; i < n; i++ {
		p := bytes.Repeat([]byte{byte(i + 1)}, 4096)
		if err := cc.Write(ctx, uint64(i), 0, p, false); err != nil {
			t.Fatal(err)
		}
	}
	reqs := make([]BatchReq, n)
	bufs := make([][]byte, n)
	for i := range reqs {
		bufs[i] = make([]byte, 4096)
		reqs[i] = BatchReq{Op: OpRead, OID: uint64(i), P: bufs[i]}
	}
	results := make([]BatchResult, n)

	start := time.Now()
	landed := make([]time.Duration, n)
	var landedMu sync.Mutex
	if err := cc.BatchEach(ctx, reqs, results, func(i int) {
		landedMu.Lock()
		landed[i] = time.Since(start)
		landedMu.Unlock()
	}); err != nil {
		t.Fatalf("batch: %v", err)
	}
	total := time.Since(start)

	// Every slot must be filled with the right data, regardless of the
	// order the replies arrived in.
	for i := range results {
		if results[i].Status != StatusOK || results[i].Value != 4096 {
			t.Fatalf("sub-op %d: %+v", i, results[i])
		}
		if !bytes.Equal(bufs[i], bytes.Repeat([]byte{byte(i + 1)}, 4096)) {
			t.Fatalf("sub-op %d: data mismatch (destinations crossed)", i)
		}
	}

	// The slow slot (OID 1) must have taken ~the full delay.
	if landed[1] < 250*time.Millisecond {
		t.Fatalf("slow slot landed at %v: expected ~300ms", landed[1])
	}
	// The fast slots must have landed well before the slow one — this is
	// the head-of-line removal. If any fast slot waited for the slow one
	// it would land at ~300ms too.
	for i := 0; i < n; i++ {
		if i == 1 {
			continue
		}
		if landed[i] > 100*time.Millisecond {
			t.Fatalf("fast slot %d landed at %v: it waited for the slow read", i, landed[i])
		}
	}
	// The whole batch is bounded by the slow read, not the sum.
	if total > 600*time.Millisecond {
		t.Fatalf("batch took %v: reads were serialized", total)
	}
	if err := cc.Ping(ctx); err != nil {
		t.Fatalf("ping after any-order batch: %v", err)
	}
}

// TestBatchEachInOrderCompat: a server that does NOT advertise
// capBatchAnyOrder answers in sub-op order. BatchEach must still fill
// every slot correctly and fire the callback in sub-op order.
func TestBatchEachInOrderCompat(t *testing.T) {
	be := newMemBackend(1 << 20)
	addr, shutdown := startServer(t, be)
	defer shutdown()

	cc, err := Dial(addr, "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	// Force the in-order decode path even though the server advertises
	// any-order: this exercises the legacy positional reply stream.
	cc.batchAnyOrder = false
	ctx := context.Background()

	const n = 8
	for i := 0; i < n; i++ {
		p := bytes.Repeat([]byte{byte(i + 1)}, 4096)
		if err := cc.Write(ctx, uint64(i), 0, p, false); err != nil {
			t.Fatal(err)
		}
	}
	reqs := make([]BatchReq, n)
	bufs := make([][]byte, n)
	for i := range reqs {
		bufs[i] = make([]byte, 4096)
		reqs[i] = BatchReq{Op: OpRead, OID: uint64(i), P: bufs[i]}
	}
	results := make([]BatchResult, n)

	var order []int
	if err := cc.BatchEach(ctx, reqs, results, func(i int) {
		order = append(order, i)
	}); err != nil {
		t.Fatalf("batch: %v", err)
	}
	for i := range results {
		if results[i].Status != StatusOK || results[i].Value != 4096 {
			t.Fatalf("sub-op %d: %+v", i, results[i])
		}
		if !bytes.Equal(bufs[i], bytes.Repeat([]byte{byte(i + 1)}, 4096)) {
			t.Fatalf("sub-op %d: data mismatch", i)
		}
	}
	// In-order mode: the callback must fire in sub-op order.
	if len(order) != n {
		t.Fatalf("callback fired %d times, want %d", len(order), n)
	}
	for i, got := range order {
		if got != i {
			t.Fatalf("callback order[%d]=%d: in-order mode must fire in sub-op order", i, got)
		}
	}
	if err := cc.Ping(ctx); err != nil {
		t.Fatalf("ping after in-order batch: %v", err)
	}
}

// delayWriteBackend delays WriteAt and tracks peak concurrent backend
// writes, standing in for a slow O_DIRECT store.
type delayWriteBackend struct {
	*memBackend
	delay     time.Duration
	mu        sync.Mutex
	cur, peak int
}

func (b *delayWriteBackend) WriteAt(ctx context.Context, oid, off uint64, p []byte) error {
	b.mu.Lock()
	b.cur++
	if b.cur > b.peak {
		b.peak = b.cur
	}
	b.mu.Unlock()
	time.Sleep(b.delay)
	b.mu.Lock()
	b.cur--
	b.mu.Unlock()
	return b.memBackend.WriteAt(ctx, oid, off, p)
}

// TestBatchWritesRunConcurrently: a run of write sub-ops is executed in
// parallel (the batch costs ~one backend latency, not the sum), each into
// its own object, with replies still in sub-op order.
func TestBatchWritesRunConcurrently(t *testing.T) {
	be := &delayWriteBackend{memBackend: newMemBackend(1 << 20), delay: 20 * time.Millisecond}
	addr, shutdown := startServer(t, be)
	defer shutdown()
	cc, err := Dial(addr, "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx := context.Background()

	const n = 32
	reqs := make([]BatchReq, n)
	for i := range reqs {
		reqs[i] = BatchReq{Op: OpWrite, OID: uint64(300 + i), Payload: bytes.Repeat([]byte{byte(i + 1)}, 4096)}
	}
	results := make([]BatchResult, n)
	start := time.Now()
	if err := cc.Batch(ctx, reqs, results); err != nil {
		t.Fatalf("batch: %v", err)
	}
	took := time.Since(start)
	for i, r := range results {
		if r.Status != StatusOK || r.Value != 4096 {
			t.Fatalf("sub-op %d: %+v", i, r)
		}
	}
	// Verify every object holds its own payload (no crossed payloads).
	for i := 0; i < n; i++ {
		buf := make([]byte, 4096)
		if _, err := cc.Read(ctx, uint64(300+i), 0, buf); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buf, bytes.Repeat([]byte{byte(i + 1)}, 4096)) {
			t.Fatalf("object %d: data mismatch (payloads crossed)", i)
		}
	}
	// Serial execution would take n*delay = 640ms.
	if took > time.Duration(n)*be.delay/2 {
		t.Fatalf("batch of %d writes took %v: sub-writes were serialized", n, took)
	}
	if be.peak < 2 {
		t.Fatalf("peak concurrent backend writes = %d, want > 1", be.peak)
	}
	if err := cc.Ping(ctx); err != nil {
		t.Fatalf("ping after batch: %v", err)
	}
}

// TestBatchWriteRunIsReadBarrier: a run of consecutive writes is flushed
// (all applied) before a following read runs, so the reads see the written
// data — not a partial run.
func TestBatchWriteRunIsReadBarrier(t *testing.T) {
	be := &delayWriteBackend{memBackend: newMemBackend(1 << 20), delay: time.Millisecond}
	addr, shutdown := startServer(t, be)
	defer shutdown()
	cc, err := Dial(addr, "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx := context.Background()

	// A run of two writes (distinct OIDs), then a read of each. Both reads
	// must see the written data: the whole write run is applied before the
	// reads run.
	reqs := []BatchReq{
		{Op: OpWrite, OID: 400, Payload: bytes.Repeat([]byte{0x11}, 4096)},
		{Op: OpWrite, OID: 401, Payload: bytes.Repeat([]byte{0x22}, 4096)},
		{Op: OpRead, OID: 400, P: make([]byte, 4096)},
		{Op: OpRead, OID: 401, P: make([]byte, 4096)},
	}
	results := make([]BatchResult, len(reqs))
	if err := cc.Batch(ctx, reqs, results); err != nil {
		t.Fatalf("batch: %v", err)
	}
	for i, r := range results {
		if r.Status != StatusOK {
			t.Fatalf("sub-op %d: %+v", i, r)
		}
	}
	if !bytes.Equal(reqs[2].P, bytes.Repeat([]byte{0x11}, 4096)) {
		t.Fatal("read of OID 400 saw a partial write run")
	}
	if !bytes.Equal(reqs[3].P, bytes.Repeat([]byte{0x22}, 4096)) {
		t.Fatal("read of OID 401 saw a partial write run")
	}
}

// TestBatchWriteIsReadBarrier: reads are only parallelized within a run;
// a write sub-op splits runs, so the read before it sees the old data and
// the read after it sees the new data.
func TestBatchWriteIsReadBarrier(t *testing.T) {
	be := &delayReadBackend{memBackend: newMemBackend(1 << 20), delay: time.Millisecond}
	addr, shutdown := startServer(t, be)
	defer shutdown()
	cc, err := Dial(addr, "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx := context.Background()

	oldData := bytes.Repeat([]byte{0xAA}, 4096)
	newData := bytes.Repeat([]byte{0x55}, 4096)
	if err := cc.Write(ctx, 400, 0, oldData, false); err != nil {
		t.Fatal(err)
	}
	before, after, other := make([]byte, 4096), make([]byte, 4096), make([]byte, 4096)
	reqs := []BatchReq{
		{Op: OpRead, OID: 400, P: before},
		{Op: OpRead, OID: 400, P: other},
		{Op: OpWrite, OID: 400, Payload: newData},
		{Op: OpRead, OID: 400, P: after},
	}
	results := make([]BatchResult, len(reqs))
	if err := cc.Batch(ctx, reqs, results); err != nil {
		t.Fatalf("batch: %v", err)
	}
	for i, r := range results {
		if r.Status != StatusOK {
			t.Fatalf("sub-op %d: %+v", i, r)
		}
	}
	if !bytes.Equal(before, oldData) || !bytes.Equal(other, oldData) {
		t.Fatal("read before the write saw the new data: write reordered ahead of reads")
	}
	if !bytes.Equal(after, newData) {
		t.Fatal("read after the write saw the old data: read reordered ahead of the write")
	}
}

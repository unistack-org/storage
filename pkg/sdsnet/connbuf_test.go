package sdsnet

import (
	"bytes"
	"context"
	"testing"
	"time"
)

// TestConnRWReleaseLargeBufs checks the buffer-release rule directly:
// buffers that grew past keepConnBuf are dropped, small ones are kept,
// and both reallocate correctly after release.
func TestConnRWReleaseLargeBufs(t *testing.T) {
	rw := &connRW{}

	// Grow both buffers past the threshold.
	rw.getBuf(2 << 20)
	rw.readBuf(2 << 20)
	if cap(rw.b) <= keepConnBuf {
		t.Fatalf("b cap %d should exceed keepConnBuf", cap(rw.b))
	}
	if cap(rw.rb) <= keepConnBuf {
		t.Fatalf("rb cap %d should exceed keepConnBuf", cap(rw.rb))
	}

	rw.releaseLargeBufs()
	if rw.b != nil {
		t.Fatalf("b should be nil after release, got cap %d", cap(rw.b))
	}
	if rw.rb != nil {
		t.Fatalf("rb should be nil after release, got cap %d", cap(rw.rb))
	}

	// Both must reallocate and serve the requested size.
	b := rw.getBuf(4096)
	if len(b) != 4096 {
		t.Fatalf("getBuf after release: len %d", len(b))
	}
	rb := rw.readBuf(4096)
	if len(rb) != 4096 {
		t.Fatalf("readBuf after release: len %d", len(rb))
	}

	// A buffer at or below the threshold must be kept, not released.
	rw2 := &connRW{}
	rw2.getBuf(keepConnBuf) // exactly the threshold: not > keepConnBuf
	rw2.releaseLargeBufs()
	if rw2.b == nil {
		t.Fatalf("b at threshold should be kept, got nil")
	}
}

// TestLargeBatchReadThenReuse is the end-to-end guard for 03b: a burst of
// large batch reads grows the per-connection destination buffer, the
// release drops it, and the connection keeps serving (Ping + a small read
// + a single large read) without a reconnect.
func TestLargeBatchReadThenReuse(t *testing.T) {
	const (
		n   = 4
		sz  = 1 << 20 // 1 MiB per op
		oid = 7
	)
	be := newMemBackend(1 << 22) // 4 MiB
	addr, shutdown := startServer(t, be)
	defer shutdown()

	cc, err := Dial(addr, "vol0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx := context.Background()

	// Seed distinct 1 MiB patterns.
	wreqs := make([]BatchReq, n)
	wres := make([]BatchResult, n)
	for i := 0; i < n; i++ {
		p := make([]byte, sz)
		for j := range p {
			p[j] = byte(i + j%251)
		}
		wreqs[i] = BatchReq{Op: OpWrite, OID: oid, Offset: uint64(i * sz), Payload: p}
	}
	if err := cc.Batch(ctx, wreqs, wres); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	for i, r := range wres {
		if r.Status != StatusOK || r.Err != nil {
			t.Fatalf("write sub-op %d: %+v", i, r)
		}
	}

	// Read the same 4 × 1 MiB back in one batch. This grows rw.rb to ~4 MiB
	// and, on flush, releaseLargeBufs drops it.
	rreqs := make([]BatchReq, n)
	rres := make([]BatchResult, n)
	for i := 0; i < n; i++ {
		rreqs[i] = BatchReq{Op: OpRead, OID: oid, Offset: uint64(i * sz), P: make([]byte, sz)}
	}
	if err := cc.Batch(ctx, rreqs, rres); err != nil {
		t.Fatalf("read batch: %v", err)
	}
	for i, r := range rres {
		if r.Status != StatusOK || r.Err != nil {
			t.Fatalf("read sub-op %d: %+v", i, r)
		}
		if r.Value != sz {
			t.Fatalf("read sub-op %d: value %d", i, r.Value)
		}
		want := make([]byte, sz)
		for j := range want {
			want[j] = byte(i + j%251)
		}
		if !bytes.Equal(rreqs[i].P, want) {
			t.Fatalf("read sub-op %d: data mismatch", i)
		}
	}

	// The connection must still work after the large batch: Ping, a small
	// read, and a single large read (exercises the rw.b path).
	if err := cc.Ping(ctx); err != nil {
		t.Fatalf("ping after large batch: %v", err)
	}
	small := make([]byte, 4096)
	if _, err := cc.Read(ctx, oid, 0, small); err != nil {
		t.Fatalf("small read after large batch: %v", err)
	}
	big := make([]byte, sz)
	if _, err := cc.Read(ctx, oid, 0, big); err != nil {
		t.Fatalf("large read after large batch: %v", err)
	}
	want := make([]byte, sz)
	for j := range want {
		want[j] = byte(j % 251)
	}
	if !bytes.Equal(big, want) {
		t.Fatalf("large read after large batch: data mismatch")
	}
}

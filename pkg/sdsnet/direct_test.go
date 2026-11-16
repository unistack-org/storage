package sdsnet

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// opResult captures the outcome of one op through a pool, both the
// returned values and the *Error (Op/Status/Value) when it failed.
type opResult struct {
	n       int
	u, f, t uint64
	exists  bool
	size    uint64
	errOp   Op
	errSt   Status
	errVal  uint64
	hadErr  bool
}

func resOf(n int, err error) opResult {
	var r opResult
	r.n = n
	var e *Error
	if errors.As(err, &e) {
		r.hadErr = true
		r.errOp, r.errSt, r.errVal = e.Op, e.Status, e.Value
	}
	return r
}

func (r opResult) equal(o opResult) bool {
	return r.n == o.n && r.u == o.u && r.f == o.f && r.t == o.t &&
		r.exists == o.exists && r.size == o.size && r.hadErr == o.hadErr &&
		r.errOp == o.errOp && r.errSt == o.errSt && r.errVal == o.errVal
}

// runSeq runs one deterministic sequence of ops through a pool and
// returns a result per case. The sequence mutates the shared backend, so
// it must be run identically against the wire pool and the direct pool to
// compare like-for-like (state after each op is the same on both paths).
func runSeq(ctx context.Context, be *memBackend, pp *Pool) []opResult {
	payload := make([]byte, 8192)
	for i := range payload {
		payload[i] = byte(i)
	}
	out := make([]byte, 8192)
	var rs []opResult
	add := func(fn func() opResult) { rs = append(rs, fn()) }

	add(func() opResult {
		err := pp.Write(ctx, 1, 2048, payload, false)
		return resOf(0, err)
	})
	add(func() opResult {
		err := pp.Write(ctx, 2, 0, payload, true) // FUA
		return resOf(0, err)
	})
	add(func() opResult {
		n, err := pp.Read(ctx, 1, 2048, out)
		return resOf(n, err)
	})
	add(func() opResult { // read of an object never written
		n, err := pp.Read(ctx, 9, 0, out)
		return resOf(n, err)
	})
	add(func() opResult { // read past the end of the store
		n, err := pp.Read(ctx, 1, be.Size(), out)
		return resOf(n, err)
	})
	add(func() opResult {
		err := pp.WriteZeroes(ctx, 1, 2048, 4096, true, false) // hole
		return resOf(0, err)
	})
	add(func() opResult {
		err := pp.WriteZeroes(ctx, 1, 0, 4096, false, false)
		return resOf(0, err)
	})
	add(func() opResult {
		err := pp.Trim(ctx, 1, 2048, 4096)
		return resOf(0, err)
	})
	add(func() opResult {
		err := pp.Sync(ctx)
		return resOf(0, err)
	})
	add(func() opResult { // stat present
		size, exists, err := pp.Stat(ctx, 1)
		return func() opResult { r := resOf(0, err); r.size, r.exists = size, exists; return r }()
	})
	add(func() opResult { // stat absent
		size, exists, err := pp.Stat(ctx, 9)
		return func() opResult { r := resOf(0, err); r.size, r.exists = size, exists; return r }()
	})
	add(func() opResult { // statinfo present
		alloc, exists, err := pp.StatInfo(ctx, 1)
		return func() opResult { r := resOf(0, err); r.size, r.exists = alloc, exists; return r }()
	})
	add(func() opResult { // statinfo absent
		alloc, exists, err := pp.StatInfo(ctx, 9)
		return func() opResult { r := resOf(0, err); r.size, r.exists = alloc, exists; return r }()
	})
	add(func() opResult { // remove absent (idempotent)
		err := pp.Remove(ctx, 9)
		return resOf(0, err)
	})
	add(func() opResult { // statdisk: mem backend has no fs → NotSupp
		u, f, t, err := pp.StatDisk(ctx)
		return func() opResult { r := resOf(0, err); r.u, r.f, r.t = u, f, t; return r }()
	})
	add(func() opResult {
		err := pp.Ping(ctx)
		return resOf(0, err)
	})

	// Batch: 5 reads + 1 write, positional results.
	reqs := []BatchReq{
		{Op: OpRead, OID: 1, Offset: 0, P: out[:4096]},
		{Op: OpRead, OID: 2, Offset: 0, P: out[:4096]},
		{Op: OpRead, OID: 1, Offset: 4096, P: out[:4096]},
		{Op: OpRead, OID: 9, Offset: 0, P: out[:4096]},         // absent
		{Op: OpRead, OID: 1, Offset: be.Size(), P: out[:4096]}, // EOF
		{Op: OpWrite, OID: 3, Offset: 0, Payload: payload[:1024]},
	}
	res := make([]BatchResult, len(reqs))
	add(func() opResult {
		err := pp.BatchEach(ctx, reqs, res, nil)
		r := resOf(0, err)
		for _, b := range res {
			if b.Status != StatusOK {
				r.hadErr = true
				r.errSt, r.errVal = b.Status, b.Value
				break
			}
		}
		return r
	})
	return rs
}

// TestDirectEquivalence proves the in-process call path returns the same
// results and the same *Error (Op/Status/Value) as the wire path for
// every op, including the NotFound/EOF/NotSupp special cases and a batch.
func TestDirectEquivalence(t *testing.T) {
	be := newMemBackend(1 << 20)
	addr, srv, shutdown := startServerExports(t, map[string]Backend{"fs": be})
	defer shutdown()
	ctx := context.Background()

	wire := NewPool(addr, "fs")
	defer wire.Close()
	d, err := srv.Direct("fs")
	if err != nil {
		t.Fatalf("Direct: %v", err)
	}
	direct := NewPool("", "fs")
	direct.Direct = d
	defer direct.Close()

	// Warm both pools (dials / first-touch allocations) before comparing.
	// The mem backend reads an absent object back as zeroes (OK), so the
	// warm read must succeed on both paths.
	if _, err := wire.Read(ctx, 9, 0, make([]byte, 4)); err != nil {
		t.Fatalf("warm wire read: %v", err)
	}
	if _, err := direct.Read(ctx, 9, 0, make([]byte, 4)); err != nil {
		t.Fatalf("warm direct read: %v", err)
	}

	wr := runSeq(ctx, be, wire)
	dr := runSeq(ctx, be, direct)
	if len(wr) != len(dr) {
		t.Fatalf("result length %d != %d", len(wr), len(dr))
	}
	for i := range wr {
		if !wr[i].equal(dr[i]) {
			t.Fatalf("op %d mismatch:\n wire  = %+v\n direct = %+v", i, wr[i], dr[i])
		}
	}
}

// TestDirectStatFSEquivalence checks the one op whose payload must be
// copied out (StatFS, 24 bytes) against a backend that answers it.
func TestDirectStatFSEquivalence(t *testing.T) {
	be := &statFSBackend{memBackend: newMemBackend(1 << 20), usage: 11, free: 22, total: 33}
	addr, srv, shutdown := startServerExports(t, map[string]Backend{"fs": be})
	defer shutdown()
	ctx := context.Background()

	wire := NewPool(addr, "fs")
	defer wire.Close()
	d, err := srv.Direct("fs")
	if err != nil {
		t.Fatal(err)
	}
	direct := NewPool("", "fs")
	direct.Direct = d
	defer direct.Close()

	wu, wf, wt, werr := wire.StatDisk(ctx)
	if werr != nil {
		t.Fatalf("wire StatDisk: %v", werr)
	}
	du, df, dt, derr := direct.StatDisk(ctx)
	if derr != nil {
		t.Fatalf("direct StatDisk: %v", derr)
	}
	if wu != du || wf != df || wt != dt || wu != 11 || wf != 22 || wt != 33 {
		t.Fatalf("StatDisk mismatch: wire %d/%d/%d direct %d/%d/%d", wu, wf, wt, du, df, dt)
	}
}

// TestDirectFencing proves epoch fencing is identical over the wire and
// in-process: a stale epoch gets StatusStale carrying the demanded epoch,
// and a fresh epoch passes.
func TestDirectFencing(t *testing.T) {
	be := newMemBackend(1 << 20)
	addr, srv, shutdown := startServerExports(t, map[string]Backend{"v": be})
	defer shutdown()
	ctx := context.Background()

	srv.SetMinEpoch(7)
	wire := NewPool(addr, "v")
	wire.SetEpoch(5)
	defer wire.Close()
	d, err := srv.Direct("v")
	if err != nil {
		t.Fatal(err)
	}
	direct := NewPool("", "v")
	direct.Direct = d
	direct.SetEpoch(5)
	defer direct.Close()

	payload := []byte("hello")
	var wr, dr opResult
	wr = resOf(0, wire.Write(ctx, 1, 0, payload, false))
	dr = resOf(0, direct.Write(ctx, 1, 0, payload, false))
	if !wr.equal(dr) {
		t.Fatalf("stale write mismatch: wire %+v direct %+v", wr, dr)
	}
	if !wr.hadErr || wr.errSt != StatusStale || wr.errVal != 7 {
		t.Fatalf("want StatusStale val 7, got %+v", wr)
	}
	// A read is fenced too; a ping is not.
	_, rerr := wire.Read(ctx, 1, 0, make([]byte, 5))
	wr = resOf(0, rerr)
	_, derr := direct.Read(ctx, 1, 0, make([]byte, 5))
	dr = resOf(0, derr)
	if !wr.equal(dr) || !wr.hadErr || wr.errSt != StatusStale {
		t.Fatalf("stale read mismatch: wire %+v direct %+v", wr, dr)
	}
	wr = resOf(0, wire.Ping(ctx))
	dr = resOf(0, direct.Ping(ctx))
	if !wr.equal(dr) || wr.hadErr {
		t.Fatalf("ping at stale epoch: wire %+v direct %+v", wr, dr)
	}
	// Advancing the pool epoch unblocks both identically.
	wire.SetEpoch(7)
	direct.SetEpoch(7)
	wr = resOf(0, wire.Write(ctx, 1, 0, payload, false))
	dr = resOf(0, direct.Write(ctx, 1, 0, payload, false))
	if !wr.equal(dr) || wr.hadErr {
		t.Fatalf("write at fresh epoch: wire %+v direct %+v", wr, dr)
	}
}

// TestDirectReadOnly proves a read-only server refuses the same mutations
// over the wire and in-process (StatusReadOnly) while allowing reads.
func TestDirectReadOnly(t *testing.T) {
	be := newMemBackend(1 << 20)
	s := &Server{Backend: be, ReadOnly: true}
	var serveErr atomic.Pointer[error]
	go func() {
		if err := s.Serve("127.0.0.1:0"); err != nil {
			e := err
			serveErr.Store(&e)
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for s.Addr() == "" && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if s.Addr() == "" {
		t.Fatal("server did not start")
	}
	defer s.Close()
	ctx := context.Background()

	wire := NewPool(s.Addr(), "vol0")
	defer wire.Close()
	d, err := s.Direct("vol0")
	if err != nil {
		t.Fatal(err)
	}
	direct := NewPool("", "vol0")
	direct.Direct = d
	defer direct.Close()

	payload := []byte("x")
	for _, name := range []string{"write", "writezeroes", "trim", "sync", "remove"} {
		var wr, dr opResult
		switch name {
		case "write":
			wr = resOf(0, wire.Write(ctx, 1, 0, payload, false))
			dr = resOf(0, direct.Write(ctx, 1, 0, payload, false))
		case "writezeroes":
			wr = resOf(0, wire.WriteZeroes(ctx, 1, 0, 4096, true, false))
			dr = resOf(0, direct.WriteZeroes(ctx, 1, 0, 4096, true, false))
		case "trim":
			wr = resOf(0, wire.Trim(ctx, 1, 0, 4096))
			dr = resOf(0, direct.Trim(ctx, 1, 0, 4096))
		case "sync":
			wr = resOf(0, wire.Sync(ctx))
			dr = resOf(0, direct.Sync(ctx))
		case "remove":
			wr = resOf(0, wire.Remove(ctx, 1))
			dr = resOf(0, direct.Remove(ctx, 1))
		}
		if !wr.equal(dr) || !wr.hadErr || wr.errSt != StatusReadOnly {
			t.Fatalf("%s: want StatusReadOnly, wire %+v direct %+v", name, wr, dr)
		}
	}
	// Reads pass on a read-only server.
	wr := resOf(0, wire.Ping(ctx))
	dr := resOf(0, direct.Ping(ctx))
	if !wr.equal(dr) || wr.hadErr {
		t.Fatalf("ping on read-only: wire %+v direct %+v", wr, dr)
	}
}

// TestDirectReadZeroAlloc verifies the in-process read hot path performs
// no allocations once the backend cell is warm (the spec's zero-alloc
// requirement: stack ReqHeader, no closures on the hot path).
func TestDirectReadZeroAlloc(t *testing.T) {
	be := newMemBackend(1 << 20)
	s := &Server{Backend: be}
	var serveErr atomic.Pointer[error]
	go func() {
		if err := s.Serve("127.0.0.1:0"); err != nil {
			e := err
			serveErr.Store(&e)
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for s.Addr() == "" && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if s.Addr() == "" {
		t.Fatal("server did not start")
	}
	defer s.Close()
	ctx := context.Background()

	d, err := s.Direct("vol0")
	if err != nil {
		t.Fatal(err)
	}
	pp := NewPool("", "vol0")
	pp.Direct = d
	defer pp.Close()

	// Warm the backend cell so the measured reads only copy into it.
	payload := make([]byte, 4096)
	if err := pp.Write(ctx, 1, 0, payload, false); err != nil {
		t.Fatalf("warm write: %v", err)
	}
	out := make([]byte, 4096)
	for i := 0; i < 3; i++ {
		if _, err := pp.Read(ctx, 1, 0, out); err != nil {
			t.Fatalf("warm read: %v", err)
		}
	}
	a := testing.AllocsPerRun(2000, func() {
		if _, err := pp.Read(ctx, 1, 0, out); err != nil {
			t.Fatalf("read: %v", err)
		}
	})
	if a != 0 {
		t.Fatalf("direct read allocated %.1f allocs/run, want 0", a)
	}
}

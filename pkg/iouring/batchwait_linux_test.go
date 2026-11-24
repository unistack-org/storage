//go:build linux

package iouring

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// TestSubmitBatchWaitCoalescesBurst verifies that with a batch-fill wait
// configured, a burst of ops submitted with a small gap between the first
// op and the rest is coalesced into a single io_uring_enter. The legacy
// non-blocking drain kicks the moment the work channel is momentarily
// empty, so the same pattern produces one enter per gap (the first op on
// its own, then the burst) — two enters.
func TestSubmitBatchWaitCoalescesBurst(t *testing.T) {
	const n = 10
	const batchWait = 100 * time.Millisecond

	var submits atomic.Int32
	faultEnter(t, func(toSubmit uint32, getevents bool) error {
		if !getevents && toSubmit > 0 {
			submits.Add(1)
		}
		return nil
	})

	ring, err := NewPinnedWithBatchWait(64, nil, batchWait)
	if err != nil {
		if errors.Is(err, syscall.ENOSYS) {
			t.Skipf("io_uring unavailable: %v", err)
		}
		t.Fatal(err)
	}
	defer ring.Close()

	path := filepath.Join(t.TempDir(), "obj")
	content := make([]byte, n*4096)
	for i := 0; i < n; i++ {
		copy(content[i*4096:], bytes.Repeat([]byte{byte(i + 1)}, 4096))
	}
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fd := int32(f.Fd())
	ring.RegisterFile(fd, f)

	bufs := make([][]byte, n)
	errs := make([]error, n)
	got := make([]int, n)
	var wg sync.WaitGroup
	submit := func(i int) {
		bufs[i] = make([]byte, 4096)
		wg.Add(1)
		if err := ring.SubmitSingle(Op{
			Fd: fd, Buf: bufs[i], Off: int64(i) * 4096,
			Done: func(nr int, err error) {
				got[i], errs[i] = nr, err
				wg.Done()
			},
		}); err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
	}

	// Submit the first op alone, then pause long enough for the submit
	// loop to take it and (with batchWait) enter its fill window, then
	// submit the rest as a burst. Legacy code kicks the first op on its
	// own (channel empty) and the burst on a second enter; batchWait
	// coalesces all n into one enter.
	submit(0)
	time.Sleep(20 * time.Millisecond)
	for i := 1; i < n; i++ {
		submit(i)
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("ops did not complete: ring wedged")
	}
	for i := 0; i < n; i++ {
		if errs[i] != nil || got[i] != 4096 {
			t.Fatalf("op %d: n=%d err=%v", i, got[i], errs[i])
		}
		if !bytes.Equal(bufs[i], content[i*4096:(i+1)*4096]) {
			t.Fatalf("op %d: data mismatch", i)
		}
	}

	if got := submits.Load(); got != 1 {
		t.Fatalf("submit enters = %d, want 1 (burst coalesced into one enter)", got)
	}
}

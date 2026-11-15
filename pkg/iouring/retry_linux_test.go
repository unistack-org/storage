//go:build linux

package iouring

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// faultEnter swaps enterFn for the duration of a test. The wrapper decides
// per call whether to inject an error instead of entering the kernel.
func faultEnter(t *testing.T, inject func(toSubmit uint32, getevents bool) error) {
	t.Helper()
	prev := enterFn
	enterFn = func(fd uintptr, toSubmit, minComplete uint32, getevents bool) (int, error) {
		if err := inject(toSubmit, getevents); err != nil {
			return 0, err
		}
		return prev(fd, toSubmit, minComplete, getevents)
	}
	t.Cleanup(func() { enterFn = prev })
}

// readBack submits n 4 KiB reads at distinct offsets of a file whose block
// i is filled with byte(i+1), and checks every op completes with its data.
func readBack(t *testing.T, ring Ring, n int) {
	t.Helper()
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
	for i := 0; i < n; i++ {
		bufs[i] = make([]byte, 4096)
		wg.Add(1)
		i := i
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
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("ops did not complete: ring wedged")
	}
	for i := 0; i < n; i++ {
		if errs[i] != nil || got[i] != 4096 {
			t.Fatalf("op %d: n=%d err=%v (a transient enter error leaked to the data path)", i, got[i], errs[i])
		}
		if !bytes.Equal(bufs[i], content[i*4096:(i+1)*4096]) {
			t.Fatalf("op %d: data mismatch", i)
		}
	}
}

// TestKickRetriesTransientEnter: io_uring_enter refusing a submit with
// EAGAIN/EBUSY (kernel request allocation, CQ pressure) must be retried,
// not turned into per-op errors — that surfaced as guest EIO.
func TestKickRetriesTransientEnter(t *testing.T) {
	var submits atomic.Int32
	faultEnter(t, func(toSubmit uint32, getevents bool) error {
		if getevents || toSubmit == 0 {
			return nil
		}
		switch submits.Add(1) {
		case 1, 2:
			return syscall.EAGAIN
		case 3:
			return syscall.EBUSY
		}
		return nil
	})
	ring := newTestRing(t, 64)
	defer ring.Close()
	readBack(t, ring, 64)
	if submits.Load() < 4 {
		t.Fatalf("fault injector saw %d submits, want the 3 faults plus a retry", submits.Load())
	}
}

// TestCompletionLoopSurvivesEnterErrors: an unexpected error from
// enter(GETEVENTS) used to make completionLoop return, after which no
// completion was ever delivered and every ring caller hung. EBUSY (CQ
// overflow) and an unknown errno must both be survived.
func TestCompletionLoopSurvivesEnterErrors(t *testing.T) {
	var waits atomic.Int32
	faultEnter(t, func(toSubmit uint32, getevents bool) error {
		if !getevents {
			return nil
		}
		switch waits.Add(1) {
		case 1:
			return syscall.EBUSY
		case 2:
			return syscall.EFAULT // not a known-transient errno
		}
		return nil
	})
	ring := newTestRing(t, 32)
	defer ring.Close()
	readBack(t, ring, 32)
	// And again: the loop is still alive after the faults.
	readBack(t, ring, 32)
	if waits.Load() < 3 {
		t.Fatalf("fault injector saw %d getevents waits, want the faults plus more", waits.Load())
	}
}

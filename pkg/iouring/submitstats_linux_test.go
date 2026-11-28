//go:build linux

package iouring

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// TestSubmitStats verifies the submit counters: N ops read through the
// ring yield ops == N and at least one enter. The upper bound on enters is
// deliberately not asserted: kick counts retried enters too.
func TestSubmitStats(t *testing.T) {
	const n = 10
	ring := newTestRing(t, 64)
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
	for i := 0; i < n; i++ {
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

	enters, ops := ring.SubmitStats()
	if ops != n {
		t.Fatalf("submit ops = %d, want %d", ops, n)
	}
	if enters < 1 {
		t.Fatalf("submit enters = %d, want >= 1", enters)
	}
}

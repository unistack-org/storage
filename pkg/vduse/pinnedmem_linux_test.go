//go:build linux

package vduse

import (
	"bytes"
	"testing"
)

// TestPinnedMemSurvivesUnlink: a request's buffers are pinned at dispatch;
// if another queue's completion (EvictAll) or an IOTLB refresh then unlinks
// the region from the shared table, a plain table lookup misses — which
// used to fail the data copy (I/O error) or silently lose the completion.
// The job's pinnedMem must keep serving both from the pinned region.
func TestPinnedMemSurvivesUnlink(t *testing.T) {
	tlb := &IOTLB{}
	// Zero-pull guest memory: a miss stays a miss (the kernel is gone).
	gm := NewGuestMemWithPull(tlb, func(uint64, uint64) error { return ErrNotMapped })
	backing := make([]byte, 0x1000)
	copy(backing[0x100:], "payload!")
	tlb.Add(Region{Start: 0x10000, Last: 0x10FFF, Mem: backing})

	data, err := gm.Acquire(0x10100, 8)
	if err != nil {
		t.Fatal(err)
	}
	status, err := gm.Acquire(0x10800, 1)
	if err != nil {
		t.Fatal(err)
	}
	m := &pinnedMem{refs: []*RegionRef{data, status}, gm: gm}

	// Another request's completion evicts the shared region.
	tlb.EvictAll([]uint64{0x10000}, evictMaxSize)
	if _, err := gm.Slice(0x10100, 8); err == nil {
		t.Fatal("test setup: table lookup still finds the unlinked region")
	}

	got := make([]byte, 8)
	if err := m.Read(got, 0x10100); err != nil || !bytes.Equal(got, []byte("payload!")) {
		t.Fatalf("pinned read = %q, %v", got, err)
	}
	if err := m.Write([]byte{StatusIOErr}, 0x10800); err != nil {
		t.Fatalf("pinned status write: %v", err)
	}
	if backing[0x800] != StatusIOErr {
		t.Fatal("status byte did not land in the pinned region")
	}
	// An address no pin covers falls back to the table (and misses here).
	if _, err := m.Slice(0x20000, 4); err == nil {
		t.Fatal("unpinned address unexpectedly resolved")
	}
	data.Release()
	status.Release()
}

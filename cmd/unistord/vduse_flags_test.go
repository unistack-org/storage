package main

import (
	"flag"
	"testing"
)

func TestRegisterVDUSEFlagsDefaults(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	v := registerVDUSEFlags(fs)

	if err := fs.Parse(nil); err != nil {
		t.Fatalf("Parse(nil) error: %v", err)
	}

	if !v.ReadAhead {
		t.Errorf("ReadAhead default = %v, want true", v.ReadAhead)
	}
	if v.ReadAheadWindow != 0 {
		t.Errorf("ReadAheadWindow default = %d, want 0", v.ReadAheadWindow)
	}
	if v.Queues != 1 {
		t.Errorf("Queues default = %d, want 1", v.Queues)
	}
	if v.BounceSize != 0 {
		t.Errorf("BounceSize default = %d, want 0 (leave kernel default untouched)", v.BounceSize)
	}
}

func TestRegisterVDUSEFlagsParse(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	v := registerVDUSEFlags(fs)

	args := []string{
		"-vduse-readahead=false",
		"-vduse-readahead-window=524288",
		"-vduse-queues=4",
		"-vduse-bounce-size=1048576",
	}
	if err := fs.Parse(args); err != nil {
		t.Fatalf("Parse(%v) error: %v", args, err)
	}

	if v.ReadAhead {
		t.Errorf("ReadAhead = %v, want false", v.ReadAhead)
	}
	if v.ReadAheadWindow != 524288 {
		t.Errorf("ReadAheadWindow = %d, want 524288", v.ReadAheadWindow)
	}
	if v.Queues != 4 {
		t.Errorf("Queues = %d, want 4", v.Queues)
	}
	if v.BounceSize != 1048576 {
		t.Errorf("BounceSize = %d, want 1048576", v.BounceSize)
	}
}

func TestRegisterVDUSEFlagsBounceSizeZero(t *testing.T) {
	// Explicit 0 must parse to 0 (don't touch kernel default), not error.
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	v := registerVDUSEFlags(fs)

	if err := fs.Parse([]string{"-vduse-bounce-size=0"}); err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if v.BounceSize != 0 {
		t.Errorf("BounceSize = %d, want 0", v.BounceSize)
	}
}

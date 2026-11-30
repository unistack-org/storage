// Command gen parses the vendored Linux uapi headers (headers/linux/*.h,
// pinned by headers/VERSION) with a small pure-Go C preprocessor, parser,
// expression evaluator and struct-layout engine, and emits Go const files
// into the parent package. It replaces hand-hardcoded kernel ABI constants.
//
// It runs via `go generate` in internal/kernelabi, so the working directory
// is internal/kernelabi and the headers live in headers/linux.
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// headerFiles are the vendored uapi headers, in dependency order. The
// generator loads exactly these; every other #include (asm/types.h,
// linux/const.h, ...) is ignored and its symbols come from the seed table
// in layout.go.
var headerFiles = []string{
	"types.h",
	"netlink.h",
	"genetlink.h",
	"nbd-netlink.h",
	"nbd.h",
	"io_uring.h",
	"virtio_types.h",
	"virtio_ids.h",
	"virtio_config.h",
	"virtio_ring.h",
	"virtio_blk.h",
	"vduse.h",
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "gen: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	// go generate sets cwd to the package dir (internal/kernelabi).
	verRaw, err := os.ReadFile("headers/VERSION")
	if err != nil {
		return fmt.Errorf("read headers/VERSION: %w", err)
	}
	kernelVersion := strings.TrimSpace(string(verRaw))

	var srcs []string
	for _, h := range headerFiles {
		p := filepath.Join("headers", "linux", h)
		b, err := os.ReadFile(p)
		if err != nil {
			return fmt.Errorf("read header %s: %w", h, err)
		}
		srcs = append(srcs, string(b))
	}

	defs := newProcessor()
	for i, src := range srcs {
		toks, err := lex(src)
		if err != nil {
			return fmt.Errorf("lex %s: %w", headerFiles[i], err)
		}
		if err := defs.run(toks, headerFiles[i]); err != nil {
			return fmt.Errorf("header %s: %w", headerFiles[i], err)
		}
	}

	pr := newParser(defs)
	if err := pr.collect(); err != nil {
		return fmt.Errorf("parse: %w", err)
	}

	// Sanity: fail loudly if a struct we emit sizes for did not parse.
	for _, s := range []string{
		"io_uring_sqe", "io_uring_cqe", "io_uring_params",
		"vduse_dev_config", "vduse_dev_request", "vduse_dev_response",
		"vduse_vq_info", "vduse_vq_config", "vduse_iotlb_entry",
		"vduse_iova_umem", "virtio_blk_config",
	} {
		if _, ok := pr.structs[s]; !ok {
			return fmt.Errorf("struct %s not parsed", s)
		}
	}

	lay := newLayout(pr)
	tab := lay.layoutAll()

	// Grounded sanity: assert key sizes computed by the layout engine.
	var bad []string
	for name, want := range map[string]uint64{
		"io_uring_sqe":       64,
		"vduse_dev_config":   336,
		"virtio_blk_config":  96,
		"nbd_request":        28,
		"vduse_dev_request":  152,
		"vduse_dev_response": 152,
	} {
		lr, ok := tab[name]
		if !ok || lr.Size != want {
			bad = append(bad, fmt.Sprintf("%s: got %d, want %d", name, lr.Size, want))
		}
	}
	if len(bad) > 0 {
		return fmt.Errorf("layout sanity check failed: %s", strings.Join(bad, "; "))
	}

	emitter := newEmitter(kernelVersion, pr, lay)
	for _, f := range emitter.files() {
		if err := os.WriteFile(f.name, []byte(f.body), 0o644); err != nil {
			return err
		}
	}
	return nil
}

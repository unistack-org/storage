// Package kernelabi exposes Linux kernel ABI constants (ioctl numbers,
// feature flags, message opcodes, struct sizes/offsets) as Go constants.
//
// They are generated from the vendored uapi headers in headers/linux (pinned
// by headers/VERSION, fetched by scripts/fetch-kernel-headers.sh) by the pure
// Go generator in gen/. No cgo is involved: the generator parses the C
// headers directly. Regenerate with:
//
//	go generate ./internal/kernelabi/...
//
// The *_consts.go files in this directory are produced by that generator and
// must not be edited by hand.
package kernelabi

//go:generate go run ./gen

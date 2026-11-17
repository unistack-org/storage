//go:build !linux

package main

import (
	"context"
	"errors"
	"log"

	"github.com/unistack-org/storage/pkg/nbd"
)

// errNBDNetlinkUnsupported answers -nbd-netlink on platforms without the
// kernel generic-netlink NBD client (i.e. non-Linux).
var errNBDNetlinkUnsupported = errors.New("nbd-netlink requires Linux (the kernel generic-netlink nbd family); this binary was built for a non-Linux platform")

// startNBDNetlink is a non-Linux stub: it fails when -nbd-netlink specs were
// requested, otherwise returns nil.
func startNBDNetlink(ctx context.Context, logger *log.Logger, es []*nbd.Export, specs []string, trim, writeZeroes bool) error {
	if len(specs) > 0 {
		return errNBDNetlinkUnsupported
	}
	return nil
}

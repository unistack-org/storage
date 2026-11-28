//go:build !linux

package main

import (
	"context"
	"errors"
	"log"

	"github.com/unistack-org/storage/pkg/client"
	"github.com/unistack-org/storage/pkg/nbd"
)

// errNBDNetlinkUnsupported answers -nbd-netlink on platforms without the
// kernel generic-netlink NBD client (i.e. non-Linux).
var errNBDNetlinkUnsupported = errors.New("nbd-netlink requires Linux (the kernel generic-netlink nbd family); this binary was built for a non-Linux platform")

// errNBDNetlinkKernelUnavailable is the Linux-only "kernel's netlink NBD
// interface not usable here" state (see nbd_netlink_linux.go). The non-Linux
// stub never returns it; it is defined here so the platform-independent
// admin API can map it to 501 on every platform.
var errNBDNetlinkKernelUnavailable = errors.New("nbd-netlink requires a usable netlink NBD kernel interface on Linux (the nbd family is missing or the kernel refused the connect; load the nbd module with `modprobe nbd`)")

// nbdNetlinkDeviceInfo is the per-device info reported by list(). It mirrors
// the Linux definition so the admin API and CLI have one shape on every
// platform.
type nbdNetlinkDeviceInfo struct {
	Name     string `json:"name"`
	Volume   string `json:"volume"`
	ReadOnly bool   `json:"read_only"`
	Size     uint64 `json:"size"`
	Index    int    `json:"index"`
}

// nbdNetlinkManager is a non-Linux stub: every device operation answers
// errNBDNetlinkUnsupported. It exists so the admin API and CLI compile and
// behave uniformly on platforms without the kernel netlink NBD family.
type nbdNetlinkManager struct {
	logger *log.Logger
}

// newNBDNetlinkManager returns the non-Linux stub manager.
func newNBDNetlinkManager(logger *log.Logger, trim, writeZeroes bool) *nbdNetlinkManager {
	return &nbdNetlinkManager{logger: logger}
}

// add is a non-Linux stub: it always fails.
func (m *nbdNetlinkManager) add(volume string, cl *client.Cluster, readOnly bool) (nbdNetlinkDeviceInfo, bool, error) {
	return nbdNetlinkDeviceInfo{}, false, errNBDNetlinkUnsupported
}

// remove is a non-Linux stub: it always fails.
func (m *nbdNetlinkManager) remove(name string) error {
	return errNBDNetlinkUnsupported
}

// list is a non-Linux stub: it reports no devices.
func (m *nbdNetlinkManager) list() []nbdNetlinkDeviceInfo {
	return []nbdNetlinkDeviceInfo{}
}

// closeAll is a non-Linux stub: there is nothing to tear down.
func (m *nbdNetlinkManager) closeAll() {}

// startNBDNetlink is a non-Linux stub: it fails when -nbd-netlink specs were
// requested, otherwise returns nil.
func startNBDNetlink(ctx context.Context, logger *log.Logger, es []*nbd.Export, specs []string, trim, writeZeroes bool) error {
	if len(specs) > 0 {
		return errNBDNetlinkUnsupported
	}
	return nil
}

// startNBDNetlinkCluster is the non-Linux stub for the cluster-mode entry
// point.
func startNBDNetlinkCluster(ctx context.Context, logger *log.Logger, cl *client.Cluster, m *nbdNetlinkManager, specs []string) error {
	if len(specs) > 0 {
		return errNBDNetlinkUnsupported
	}
	return nil
}

//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/unistack-org/storage/pkg/client"
	"github.com/unistack-org/storage/pkg/nbd"
	"github.com/unistack-org/storage/pkg/nbd/genl"
)

// errNBDNetlinkUnsupported is the platform gate for the netlink NBD family.
// On Linux the family is always present (the nbd module is loadable), so the
// manager never returns it; it is defined here so the platform-independent
// admin API can map it to HTTP 501.
var errNBDNetlinkUnsupported = errors.New("nbd-netlink requires Linux (the kernel generic-netlink nbd family); this binary was built for a non-Linux platform")

// errNBDNetlinkKernelUnavailable answers -nbd-netlink on Linux when the
// kernel's netlink NBD interface is not usable for device creation here:
// either the "nbd" family is absent (the nbd module is not loaded) or the
// kernel refused NBD_CMD_CONNECT (e.g. missing privilege in this
// environment). The admin API maps it to 501, like errVDUSEKernelAbsent,
// so a control plane sees "unsupported here", not an internal error.
var errNBDNetlinkKernelUnavailable = errors.New("nbd-netlink requires a usable netlink NBD kernel interface on Linux (the nbd family is missing or the kernel refused the connect; load the nbd module with `modprobe nbd`)")

// nbdNetlinkDevice is one live kernel NBD device created via the generic
// netlink "nbd" family. The daemon owns the daemon-side end of a socketpair
// (served by nbd.Server.ServeConn); the kernel owns the other end and talks
// raw NBD over it. No TCP and no nbd-client are involved.
type nbdNetlinkDevice struct {
	name     string
	index    int // assigned /dev/nbdN number
	volume   string
	readOnly bool
	size     uint64
	be       nbd.Backend
}

// nbdNetlinkDeviceInfo is the per-device info reported by list().
type nbdNetlinkDeviceInfo struct {
	Name     string `json:"name"`
	Volume   string `json:"volume"`
	ReadOnly bool   `json:"read_only"`
	Size     uint64 `json:"size"`
	Index    int    `json:"index"`
}

func (d *nbdNetlinkDevice) info() nbdNetlinkDeviceInfo {
	return nbdNetlinkDeviceInfo{Name: d.name, Volume: d.volume, ReadOnly: d.readOnly, Size: d.size, Index: d.index}
}

// nbdNetlinkManager owns the live netlink NBD devices and the single
// genl.Client used to create and tear them down. The client is opened
// lazily on first device creation, so a manager that never creates a device
// (e.g. an admin API on a host with no netlink exports) never touches the
// kernel. mu guards devs and serializes the single-fd genl client: the
// kernel multiplexes replies on the socket, so two in-flight requests would
// interleave.
type nbdNetlinkManager struct {
	logger      *log.Logger
	client      *genl.Client
	trim        bool
	writeZeroes bool

	mu   sync.Mutex
	devs map[string]*nbdNetlinkDevice
}

// startNBDNetlink is the standalone boot entry point for -nbd-netlink specs.
// It creates one kernel NBD device per spec and serves the daemon-side
// socketpair end until ctx is cancelled, at which point every device is
// disconnected and the netlink socket closed.
func startNBDNetlink(ctx context.Context, logger *log.Logger, es []*nbd.Export, specs []string, trim, writeZeroes bool) error {
	m := newNBDNetlinkManager(logger, trim, writeZeroes)

	byName := map[string]*nbd.Export{}
	for _, e := range es {
		byName[e.Name] = e
	}
	for _, spec := range specs {
		expName, index, err := parseNBDNetlinkSpec(spec)
		if err != nil {
			m.closeAll()
			return fmt.Errorf("-nbd-netlink %q: %w", spec, err)
		}
		e, ok := byName[expName]
		if !ok {
			m.closeAll()
			return fmt.Errorf("-nbd-netlink %q: no such -export", spec)
		}
		if err := m.createDevice(e.Name, e.Backend, e.ReadOnly, index); err != nil {
			m.closeAll()
			return fmt.Errorf("-nbd-netlink %q: %w", spec, err)
		}
	}

	go func() {
		<-ctx.Done()
		m.closeAll()
	}()
	return nil
}

// startNBDNetlinkCluster is the cluster-mode boot entry point for
// -nbd-netlink specs. Each spec names a cluster volume (not a -export, which
// is a standalone concept); the volume is opened through the in-process
// cluster client and exposed as a kernel NBD device. This is the netlink
// analogue of -vduse vol0=dev: the data path is the full CRUSH/replication
// stack, the control path is generic netlink instead of a TCP/unix socket.
//
// It uses the shared manager m (created by main and handed to the export
// hub) so boot-time devices are visible and removable at runtime via the
// admin API, exactly like vduse/vub boot devices.
func startNBDNetlinkCluster(ctx context.Context, logger *log.Logger, cl *client.Cluster, m *nbdNetlinkManager, specs []string) error {
	for _, spec := range specs {
		volName, index, err := parseNBDNetlinkSpec(spec)
		if err != nil {
			m.closeAll()
			return fmt.Errorf("-nbd-netlink %q: %w", spec, err)
		}
		vol, err := cl.OpenVolume(ctx, volName)
		if err != nil {
			m.closeAll()
			return fmt.Errorf("-nbd-netlink %q: %w", spec, err)
		}
		readOnly := vol.Spec().ReadOnly
		if err := m.createDevice(volName, nbd.NewVolumeBackend(vol), readOnly, index); err != nil {
			m.closeAll()
			return fmt.Errorf("-nbd-netlink %q: %w", spec, err)
		}
	}

	go func() {
		<-ctx.Done()
		m.closeAll()
	}()
	return nil
}

// newNBDNetlinkManager returns a manager ready to create devices. The
// genl client is opened lazily on first device creation (see clientLocked),
// so a manager that never creates a device never touches the kernel.
func newNBDNetlinkManager(logger *log.Logger, trim, writeZeroes bool) *nbdNetlinkManager {
	return &nbdNetlinkManager{logger: logger, trim: trim, writeZeroes: writeZeroes, devs: map[string]*nbdNetlinkDevice{}}
}

// clientLocked lazily opens the genl client on first use. Callers must hold
// m.mu. The client is a single fd, so it is created once and shared by every
// device; a manager that never creates a device never opens it.
func (m *nbdNetlinkManager) clientLocked() (*genl.Client, error) {
	if m.client != nil {
		return m.client, nil
	}
	c, err := genl.NewClient()
	if err != nil {
		return nil, err
	}
	m.client = c
	return c, nil
}

// parseNBDNetlinkSpec splits "export" / "export=devnum". A missing or empty
// devnum lets the kernel pick a free device (index -1).
func parseNBDNetlinkSpec(spec string) (exp string, index int, err error) {
	exp, devnum, found := strings.Cut(spec, "=")
	if !found || devnum == "" {
		return exp, -1, nil
	}
	index, err = strconv.Atoi(devnum)
	if err != nil {
		return "", 0, fmt.Errorf("bad device number %q", devnum)
	}
	return exp, index, nil
}

// serverFlags mirrors nbd.Server.transmissionFlags for the netlink path. The
// kernel netlink client does not negotiate structured replies, so SEND_DF is
// deliberately not set (the daemon answers with simple replies).
func (m *nbdNetlinkManager) serverFlags(readOnly bool, trim, writeZeroes bool) uint64 {
	flags := uint64(genl.FlagHasFlags | genl.FlagCanMultiConn)
	if readOnly {
		flags |= genl.FlagReadOnly
	} else {
		flags |= genl.FlagSendFlush
		flags |= genl.FlagSendFUA
	}
	if trim && !readOnly {
		flags |= genl.FlagSendTrim
	}
	if writeZeroes && !readOnly {
		flags |= genl.FlagSendWriteZeroes
	}
	flags |= genl.FlagSendCache
	return flags
}

// createDevice registers one backend as a kernel NBD device and serves the
// daemon-side socketpair end. name is the export/volume name used as the
// backend identifier and the ServeConn export key. It takes m.mu; use
// createDeviceLocked when the caller already holds it.
func (m *nbdNetlinkManager) createDevice(name string, be nbd.Backend, readOnly bool, index int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.createDeviceLocked(name, be, readOnly, index)
}

// createDeviceLocked is the core of createDevice. Callers must hold m.mu.
func (m *nbdNetlinkManager) createDeviceLocked(name string, be nbd.Backend, readOnly bool, index int) error {
	cl, err := m.clientLocked()
	if err != nil {
		return err
	}
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		return fmt.Errorf("socketpair: %w", err)
	}
	kernelFD, daemonFD := fds[0], fds[1]
	for _, fd := range fds {
		_ = syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_SNDBUF, 4<<20)
		_ = syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4<<20)
	}

	// The kernel takes its own reference to the socket via sockfd_lookup, so
	// the daemon's copy of the kernel-side fd is redundant once Connect
	// succeeds and is closed here to avoid leaking it.
	cfg := genl.ConnectConfig{
		Index:       index,
		SizeBytes:   be.Size(),
		ServerFlags: m.serverFlags(readOnly, m.trim, m.writeZeroes),
		// Deliberately NOT setting CFlagDisconnectOnClose. That flag makes the
		// kernel disconnect the device the moment the last opener of /dev/nbdN
		// closes it (nbd_release in drivers/block/nbd.c). udev/blkid open the
		// device to probe it right after creation and then close it, which
		// would tear the device down ~1s after connect. The daemon is a
		// long-lived server that owns the socket, so it manages the device
		// lifecycle explicitly via netlink Disconnect (closeAll) instead.
		ClientFlags: 0,
		BackendID:   name,
		SocketFDs:   []int{kernelFD},
		// Bound how long in-flight I/O waits for a reconnect if the daemon
		// dies mid-flight; without it the kernel holds the request until the
		// block-layer timeout (30-180s) fires.
		DeadConnTimeout: 30,
	}
	assigned, err := cl.Connect(cfg)
	syscall.Close(kernelFD)
	if err != nil {
		syscall.Close(daemonFD)
		// The kernel could not create the netlink NBD device: either the
		// "nbd" family is absent (the nbd module is not loaded) or the
		// kernel refused NBD_CMD_CONNECT (e.g. no privilege in this
		// environment). Either way the kernel's netlink NBD interface is not
		// usable here, so the admin API maps it to 501 (like
		// errVDUSEKernelAbsent) instead of a bare 500.
		return fmt.Errorf("%w: %v", errNBDNetlinkKernelUnavailable, err)
	}

	// Wrap the daemon-side fd in a net.Conn for ServeConn.
	f := os.NewFile(uintptr(daemonFD), "nbd-netlink-daemon")
	conn, err := net.FileConn(f)
	f.Close()
	if err != nil {
		_ = cl.Disconnect(assigned)
		return fmt.Errorf("fileconn: %w", err)
	}

	m.devs[name] = &nbdNetlinkDevice{name: name, volume: name, index: assigned, readOnly: readOnly, size: be.Size(), be: be}

	exp := &nbd.Export{Name: name, Backend: be, ReadOnly: readOnly}
	srv := nbd.NewServer([]*nbd.Export{exp}, nbd.ServerOptions{
		Logger:            m.logger,
		EnableTrim:        m.trim,
		EnableWriteZeroes: m.writeZeroes,
	})
	go func() {
		_ = srv.ServeConn(conn, name)
	}()

	m.logger.Printf("nbd-netlink %q -> /dev/nbd%d (%s, ro=%v)", name, assigned, humanSize(be.Size()), readOnly)
	return nil
}

// add creates a runtime netlink device for a cluster volume. It is
// idempotent: re-adding an existing device answers created=false with the
// current info (a control plane retrying after a lost response must not
// fail). The genl client is a single fd, so the whole operation runs under
// m.mu to serialize it against concurrent adds/removes.
func (m *nbdNetlinkManager) add(volume string, cl *client.Cluster, readOnly bool) (nbdNetlinkDeviceInfo, bool, error) {
	if cl == nil {
		return nbdNetlinkDeviceInfo{}, false, fmt.Errorf("runtime nbd-netlink exports need cluster mode (-meta-dir)")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if d, ok := m.devs[volume]; ok {
		return d.info(), false, nil
	}
	vol, err := cl.OpenVolume(context.Background(), volume)
	if err != nil {
		return nbdNetlinkDeviceInfo{}, false, err
	}
	readOnly = readOnly || vol.Spec().ReadOnly
	if err := m.createDeviceLocked(volume, nbd.NewVolumeBackend(vol), readOnly, -1); err != nil {
		_ = vol.Close()
		return nbdNetlinkDeviceInfo{}, false, err
	}
	return m.devs[volume].info(), true, nil
}

// remove disconnects one netlink device and releases its backend. The
// kernel closes its socketpair end, so the daemon's ServeConn goroutine
// exits on its own (defer conn.Close in handleConn). Not-found is an error.
func (m *nbdNetlinkManager) remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.devs[name]
	if !ok {
		return fmt.Errorf("nbd-netlink: device %q not found", name)
	}
	if m.client != nil {
		if err := m.client.Disconnect(d.index); err != nil {
			m.logger.Printf("nbd-netlink: disconnect %q (index %d): %v", name, d.index, err)
		}
	}
	delete(m.devs, name)
	_ = d.be.Close()
	m.logger.Printf("nbd-netlink: removed %q (/dev/nbd%d)", name, d.index)
	return nil
}

// list reports every live netlink device.
func (m *nbdNetlinkManager) list() []nbdNetlinkDeviceInfo {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]nbdNetlinkDeviceInfo, 0, len(m.devs))
	for _, d := range m.devs {
		out = append(out, d.info())
	}
	return out
}

// closeAll disconnects every device, releases each backend, and closes the
// netlink socket. It is idempotent and safe when no device was ever created
// (the client is then nil).
func (m *nbdNetlinkManager) closeAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.client != nil {
		for _, d := range m.devs {
			if err := m.client.Disconnect(d.index); err != nil {
				m.logger.Printf("nbd-netlink %s disconnect: %v", d.name, err)
			}
		}
		m.client.Close()
		m.client = nil
	}
	for _, d := range m.devs {
		_ = d.be.Close()
	}
	m.devs = map[string]*nbdNetlinkDevice{}
}

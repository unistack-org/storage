//go:build linux

package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"

	"github.com/unistack-org/storage/pkg/nbd"
	"github.com/unistack-org/storage/pkg/nbd/genl"
)

// nbdNetlinkDevice is one live kernel NBD device created via the generic
// netlink "nbd" family. The daemon owns the daemon-side end of a socketpair
// (served by nbd.Server.ServeConn); the kernel owns the other end and talks
// raw NBD over it. No TCP and no nbd-client are involved.
type nbdNetlinkDevice struct {
	name  string
	index int // assigned /dev/nbdN number
}

// nbdNetlinkManager owns the live netlink NBD devices and the single
// genl.Client used to create and tear them down.
type nbdNetlinkManager struct {
	logger     *log.Logger
	client     *genl.Client
	trim       bool
	writeZeroes bool

	devs map[string]*nbdNetlinkDevice
}

// startNBDNetlink is the boot entry point for -nbd-netlink specs. It creates
// one kernel NBD device per spec and serves the daemon-side socketpair end
// until ctx is cancelled, at which point every device is disconnected and the
// netlink socket closed.
func startNBDNetlink(ctx context.Context, logger *log.Logger, es []*nbd.Export, specs []string, trim, writeZeroes bool) error {
	cl, err := genl.NewClient()
	if err != nil {
		return err
	}
	m := &nbdNetlinkManager{logger: logger, client: cl, trim: trim, writeZeroes: writeZeroes, devs: map[string]*nbdNetlinkDevice{}}

	byName := map[string]*nbd.Export{}
	for _, e := range es {
		byName[e.Name] = e
	}
	for _, spec := range specs {
		expName, index, err := parseNBDNetlinkSpec(spec)
		if err != nil {
			cl.Close()
			return fmt.Errorf("-nbd-netlink %q: %w", spec, err)
		}
		e, ok := byName[expName]
		if !ok {
			cl.Close()
			return fmt.Errorf("-nbd-netlink %q: no such -export", spec)
		}
		if err := m.create(e, index); err != nil {
			cl.Close()
			return fmt.Errorf("-nbd-netlink %q: %w", spec, err)
		}
	}

	go func() {
		<-ctx.Done()
		m.closeAll()
	}()
	return nil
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
func (m *nbdNetlinkManager) serverFlags(e *nbd.Export, trim, writeZeroes bool) uint64 {
	flags := uint64(genl.FlagHasFlags | genl.FlagCanMultiConn)
	if e.ReadOnly {
		flags |= genl.FlagReadOnly
	} else {
		flags |= genl.FlagSendFlush
		flags |= genl.FlagSendFUA
	}
	if trim && !e.ReadOnly {
		flags |= genl.FlagSendTrim
	}
	if writeZeroes && !e.ReadOnly {
		flags |= genl.FlagSendWriteZeroes
	}
	flags |= genl.FlagSendCache
	return flags
}

// create registers one export as a kernel NBD device and serves the
// daemon-side socketpair end.
func (m *nbdNetlinkManager) create(e *nbd.Export, index int) error {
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
		SizeBytes:   e.Backend.Size(),
		ServerFlags: m.serverFlags(e, m.trim, m.writeZeroes),
		ClientFlags: genl.CFlagDisconnectOnClose,
		BackendID:   e.Name,
		SocketFDs:   []int{kernelFD},
	}
	assigned, err := m.client.Connect(cfg)
	syscall.Close(kernelFD)
	if err != nil {
		syscall.Close(daemonFD)
		if strings.Contains(err.Error(), "not found") {
			return fmt.Errorf("nbd netlink family not found (load the nbd module: `modprobe nbd`): %w", err)
		}
		return err
	}

	// Wrap the daemon-side fd in a net.Conn for ServeConn.
	f := os.NewFile(uintptr(daemonFD), "nbd-netlink-daemon")
	conn, err := net.FileConn(f)
	f.Close()
	if err != nil {
		_ = m.client.Disconnect(assigned)
		return fmt.Errorf("fileconn: %w", err)
	}

	m.devs[e.Name] = &nbdNetlinkDevice{name: e.Name, index: assigned}

	srv := nbd.NewServer([]*nbd.Export{e}, nbd.ServerOptions{
		Logger:            m.logger,
		EnableTrim:        m.trim,
		EnableWriteZeroes: m.writeZeroes,
	})
	go func() {
		_ = srv.ServeConn(conn, e.Name)
	}()

	m.logger.Printf("nbd-netlink %q -> /dev/nbd%d (%s, ro=%v)", e.Name, assigned, humanSize(e.Backend.Size()), e.ReadOnly)
	return nil
}

// closeAll disconnects every device and closes the netlink socket.
func (m *nbdNetlinkManager) closeAll() {
	for _, d := range m.devs {
		if err := m.client.Disconnect(d.index); err != nil {
			m.logger.Printf("nbd-netlink %s disconnect: %v", d.name, err)
		}
	}
	m.client.Close()
}

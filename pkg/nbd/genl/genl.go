// Package genl configures NBD devices through the kernel's generic netlink
// "nbd" family (NBD_CMD_CONNECT / NBD_CMD_DISCONNECT), the same mechanism
// vitastor-nbd uses. The daemon hands a socketpair fd to the kernel, which
// owns the /dev/nbdN device and talks NBD over that socket; the daemon serves
// the other end of the socketpair. No TCP and no nbd-client are involved.
//
// The implementation is Linux-only; other platforms get a stub that returns
// ErrUnsupported so the package still builds everywhere.
package genl

import "errors"

// ErrUnsupported is returned on platforms without the Linux NBD netlink path.
var ErrUnsupported = errors.New("nbd genl: not supported on this platform")

// NBD_FLAG_* are the kernel's NBD server flags (include/uapi/linux/nbd.h).
// They share the same bit positions as the NBD transmission flags, so the
// daemon can pass its transmissionFlags() output through verbatim.
const (
	FlagHasFlags        = 1 << 0
	FlagReadOnly        = 1 << 1
	FlagSendFlush       = 1 << 2
	FlagSendFUA         = 1 << 3
	FlagRotational      = 1 << 4
	FlagSendTrim        = 1 << 5
	FlagSendWriteZeroes = 1 << 6
	FlagSendDF          = 1 << 7
	FlagCanMultiConn    = 1 << 8
	FlagSendCache       = 1 << 14
)

// NBD_CFLAG_* are the kernel's NBD client flags.
const (
	CFlagDestroyOnDisconnect = 1 << 0
	CFlagDisconnectOnClose   = 1 << 1
)

// ConnectConfig describes an NBD device to create (or reconfigure) via
// NBD_CMD_CONNECT.
type ConnectConfig struct {
	// Index is the requested device number (the N in /dev/nbdN). A negative
	// value lets the kernel pick a free device.
	Index int
	// SizeBytes is the device size in bytes (required).
	SizeBytes uint64
	// BlockSizeBytes is the logical block size; 0 lets the kernel default it.
	BlockSizeBytes uint64
	// ServerFlags are NBD_FLAG_* bits (e.g. NBD_FLAG_CAN_MULTI_CONN).
	ServerFlags uint64
	// ClientFlags are NBD_CFLAG_* bits.
	ClientFlags uint64
	// Timeout is the per-transaction timeout in seconds; 0 = kernel default.
	Timeout uint64
	// DeadConnTimeout is the idle-connection timeout in seconds; 0 = default.
	DeadConnTimeout uint64
	// BackendID is an optional identifier reported in the device list.
	BackendID string
	// SocketFDs are the daemon-side socketpair fds to hand to the kernel.
	SocketFDs []int
}

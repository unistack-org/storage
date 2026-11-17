//go:build linux

package genl

import (
	"encoding/binary"
	"fmt"
	"sync/atomic"
	"syscall"

	"golang.org/x/sys/unix"
)

// Generic netlink / genetlink ctrl constants.
const (
	afNetlink   = unix.AF_NETLINK
	sockRaw     = unix.SOCK_RAW
	netlinkGenl = unix.NETLINK_GENERIC

	genlIDCtrl  = unix.GENL_ID_CTRL // 16
	genlHdrLen  = 4                 // struct genlmsghdr
	nlmsgHdrLen = 16                // struct nlmsghdr

	nlmFRequest = unix.NLM_F_REQUEST
	nlmFAck     = unix.NLM_F_ACK

	nlmsgError = unix.NLMSG_ERROR
	nlmsgDone  = unix.NLMSG_DONE

	ctrlCmdGetFamily = 3
	ctrlCmdNewFamily = 1

	ctrlAttrFamilyID   = 1
	ctrlAttrFamilyName = 2

	nlaU16     = 2
	nlaU32     = 3
	nlaU64     = 4
	nlaString  = 5
	nlaNested  = 6
	nlaFNested = 1 << 15
)

// NBD netlink family (uapi/linux/nbd-netlink.h).
const (
	nbdFamilyName  = "nbd"
	nbdGenlVersion = 1

	nbdAttrIndex             = 1
	nbdAttrSizeBytes         = 2
	nbdAttrBlockSizeBytes    = 3
	nbdAttrTimeout           = 4
	nbdAttrServerFlags       = 5
	nbdAttrClientFlags       = 6
	nbdAttrSockets           = 7
	nbdAttrDeadConnTimeout   = 8
	nbdAttrBackendIdentifier = 10

	nbdSockItem = 1
	nbdSockFD   = 1

	nbdCmdConnect    = 1
	nbdCmdDisconnect = 2
)

var seqno atomic.Uint32

// Client is a handle to a generic netlink socket.
type Client struct {
	fd int
}

// NewClient opens a NETLINK_GENERIC socket and binds it.
func NewClient() (*Client, error) {
	fd, err := unix.Socket(afNetlink, sockRaw, netlinkGenl)
	if err != nil {
		return nil, fmt.Errorf("genl: socket: %w", err)
	}
	if err := unix.Bind(fd, &unix.SockaddrNetlink{Family: afNetlink, Pid: 0}); err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("genl: bind: %w", err)
	}
	return &Client{fd: fd}, nil
}

// Close releases the netlink socket.
func (c *Client) Close() error { return unix.Close(c.fd) }

// familyID resolves a generic netlink family name to its id via the ctrl
// family (CTRL_CMD_GETFAMILY).
func (c *Client) familyID(name string) (uint16, error) {
	msg := make([]byte, nlmsgHdrLen+genlHdrLen+4+4+len(name)+8)
	off := nlmsgHdrLen + genlHdrLen
	off = putNLA(msg, off, nlaString, []byte(name))
	finalizeMsg(msg, off, genlIDCtrl, ctrlCmdGetFamily, 1)

	reply, err := c.request(msg[:off])
	if err != nil {
		return 0, err
	}
	for _, m := range reply {
		if m.nlmsgType != genlIDCtrl || m.genlCmd != ctrlCmdNewFamily {
			continue
		}
		for _, a := range m.attrs {
			if a.typ == ctrlAttrFamilyID && len(a.data) >= 2 {
				return binary.LittleEndian.Uint16(a.data), nil
			}
		}
	}
	return 0, fmt.Errorf("genl: family %q not found", name)
}

// Connect sends NBD_CMD_CONNECT and returns the assigned device number.
func (c *Client) Connect(cfg ConnectConfig) (int, error) {
	fam, err := c.familyID(nbdFamilyName)
	if err != nil {
		return -1, err
	}

	// Pre-size: header + genl + fixed u64 attrs + per-socket nesting.
	size := nlmsgHdrLen + genlHdrLen
	size += 4 + 8 // SIZE_BYTES
	if cfg.BlockSizeBytes != 0 {
		size += 4 + 8
	}
	size += 4 + 8 // SERVER_FLAGS
	size += 4 + 8 // CLIENT_FLAGS
	if cfg.Timeout != 0 {
		size += 4 + 8
	}
	if cfg.DeadConnTimeout != 0 {
		size += 4 + 8
	}
	if cfg.Index >= 0 {
		size += 4 + 4
	}
	if cfg.BackendID != "" {
		size += 4 + len(cfg.BackendID)
	}
	// SOCKETS nest: outer header + per socket (item header + fd attr).
	size += 4
	for range cfg.SocketFDs {
		size += 4 + (4 + 4)
	}
	size = align4(size + 64)

	msg := make([]byte, size)
	off := nlmsgHdrLen + genlHdrLen
	if cfg.Index >= 0 {
		off = putNLAU32(msg, off, nbdAttrIndex, uint32(cfg.Index))
	}
	off = putNLAU64(msg, off, nbdAttrSizeBytes, cfg.SizeBytes)
	if cfg.BlockSizeBytes != 0 {
		off = putNLAU64(msg, off, nbdAttrBlockSizeBytes, cfg.BlockSizeBytes)
	}
	off = putNLAU64(msg, off, nbdAttrServerFlags, cfg.ServerFlags)
	off = putNLAU64(msg, off, nbdAttrClientFlags, cfg.ClientFlags)
	if cfg.Timeout != 0 {
		off = putNLAU64(msg, off, nbdAttrTimeout, cfg.Timeout)
	}
	if cfg.DeadConnTimeout != 0 {
		off = putNLAU64(msg, off, nbdAttrDeadConnTimeout, cfg.DeadConnTimeout)
	}
	if cfg.BackendID != "" {
		off = putNLA(msg, off, nlaString, []byte(cfg.BackendID))
	}
	// NBD_ATTR_SOCKETS (nested) -> NBD_SOCK_ITEM (nested) -> NBD_SOCK_FD (u32)
	socketsStart := off
	off = putNLAHeader(msg, off, nbdAttrSockets|nlaFNested)
	for _, fd := range cfg.SocketFDs {
		itemStart := off
		off = putNLAHeader(msg, off, nbdSockItem|nlaFNested)
		off = putNLAU32(msg, off, nbdSockFD, uint32(fd))
		finishNLA(msg, itemStart, off)
	}
	finishNLA(msg, socketsStart, off)

	finalizeMsg(msg, off, fam, nbdCmdConnect, nbdGenlVersion)

	reply, err := c.request(msg[:off])
	if err != nil {
		return -1, err
	}
	for _, m := range reply {
		if m.nlmsgType != fam {
			continue
		}
		for _, a := range m.attrs {
			if a.typ == nbdAttrIndex && len(a.data) >= 4 {
				return int(binary.LittleEndian.Uint32(a.data)), nil
			}
		}
	}
	return -1, fmt.Errorf("genl: NBD_CMD_CONNECT reply missing NBD_ATTR_INDEX")
}

// Disconnect sends NBD_CMD_DISCONNECT for the given device number.
func (c *Client) Disconnect(index int) error {
	fam, err := c.familyID(nbdFamilyName)
	if err != nil {
		return err
	}
	msg := make([]byte, nlmsgHdrLen+genlHdrLen+4+4+64)
	off := nlmsgHdrLen + genlHdrLen
	off = putNLAU32(msg, off, nbdAttrIndex, uint32(index))
	finalizeMsg(msg, off, fam, nbdCmdDisconnect, nbdGenlVersion)
	_, err = c.request(msg[:off])
	return err
}

// finalizeMsg fills in the nlmsghdr and genlmsghdr for a fully assembled
// message (payload already in place, off = total length).
func finalizeMsg(msg []byte, off int, nlmsgType uint16, genlCmd, version uint8) {
	binary.LittleEndian.PutUint32(msg[0:4], uint32(off))
	binary.LittleEndian.PutUint16(msg[4:6], nlmsgType)
	binary.LittleEndian.PutUint16(msg[6:8], nlmFRequest|nlmFAck)
	binary.LittleEndian.PutUint32(msg[8:12], seqno.Add(1))
	binary.LittleEndian.PutUint32(msg[12:16], 0) // nlmsg_pid
	msg[nlmsgHdrLen] = genlCmd
	msg[nlmsgHdrLen+1] = version
}

// request sends a netlink message and collects the reply, returning an error
// if the kernel sent NLMSG_ERROR with a non-zero errno.
func (c *Client) request(msg []byte) ([]parsedMsg, error) {
	if err := unix.Sendto(c.fd, msg, 0, &unix.SockaddrNetlink{Family: afNetlink}); err != nil {
		return nil, fmt.Errorf("genl: send: %w", err)
	}
	var out []parsedMsg
	buf := make([]byte, 1<<16)
	for {
		n, _, err := unix.Recvfrom(c.fd, buf, 0)
		if err != nil {
			if err == syscall.EINTR {
				continue
			}
			return nil, fmt.Errorf("genl: recv: %w", err)
		}
		if n < nlmsgHdrLen {
			break
		}
		for off := 0; off+nlmsgHdrLen <= n; {
			h := buf[off : off+nlmsgHdrLen]
			length := int(binary.LittleEndian.Uint32(h[0:4]))
			if length < nlmsgHdrLen || off+length > n {
				break
			}
			m := parsedMsg{
				nlmsgType:  binary.LittleEndian.Uint16(h[4:6]),
				nlmsgFlags: binary.LittleEndian.Uint16(h[6:8]),
				attrs:      parseAttrs(buf[off+nlmsgHdrLen : off+length]),
			}
			// genlmsghdr sits right after nlmsghdr for genl families.
			if m.nlmsgType >= genlIDCtrl && length >= nlmsgHdrLen+genlHdrLen {
				m.genlCmd = buf[off+nlmsgHdrLen]
			}
			if m.nlmsgType == nlmsgError {
				// nlmsgerr: int error; struct nlmsghdr msg.
				if length >= nlmsgHdrLen+4 {
					e := int32(binary.LittleEndian.Uint32(buf[off+nlmsgHdrLen : off+nlmsgHdrLen+4]))
					if e != 0 {
						return nil, fmt.Errorf("genl: kernel error %d", e)
					}
				}
				// e == 0 is the NLM_F_ACK success reply.
				break
			}
			out = append(out, m)
			if m.nlmsgType == nlmsgDone {
				return out, nil
			}
			off += align4(length)
		}
	}
	return out, nil
}

type parsedMsg struct {
	nlmsgType  uint16
	nlmsgFlags uint16
	genlCmd    uint8
	attrs      []parsedAttr
}

type parsedAttr struct {
	typ  uint16
	data []byte
}

func parseAttrs(b []byte) []parsedAttr {
	var out []parsedAttr
	for off := 0; off+4 <= len(b); {
		length := int(binary.LittleEndian.Uint16(b[off : off+2]))
		typ := binary.LittleEndian.Uint16(b[off+2 : off+4])
		if length < 4 || off+length > len(b) {
			break
		}
		out = append(out, parsedAttr{typ: typ & 0x3fff, data: b[off+4 : off+length]})
		off += align4(length)
	}
	return out
}

// putNLA appends a raw nlattr with the given type and payload.
func putNLA(msg []byte, off int, typ uint16, payload []byte) int {
	off = putNLAHeader(msg, off, typ)
	copy(msg[off:], payload)
	off += len(payload)
	finishNLA(msg, off-len(payload)-4, off)
	return align4(off)
}

// putNLAHeader writes the nlattr header (nla_len is back-filled later by
// finishNLA) and returns the offset of the payload.
func putNLAHeader(msg []byte, off int, typ uint16) int {
	binary.LittleEndian.PutUint16(msg[off+2:off+4], typ)
	return off + 4
}

// finishNLA back-fills the nla_len of the attr starting at start.
func finishNLA(msg []byte, start, end int) {
	binary.LittleEndian.PutUint16(msg[start:start+2], uint16(end-start))
}

func putNLAU32(msg []byte, off int, typ uint16, v uint32) int {
	off = putNLAHeader(msg, off, typ)
	binary.LittleEndian.PutUint32(msg[off:off+4], v)
	finishNLA(msg, off-4, off+4)
	return off + 4
}

func putNLAU64(msg []byte, off int, typ uint16, v uint64) int {
	off = putNLAHeader(msg, off, typ)
	binary.LittleEndian.PutUint64(msg[off:off+8], v)
	finishNLA(msg, off-8, off+8)
	return off + 8
}

func align4(n int) int { return (n + 3) &^ 3 }

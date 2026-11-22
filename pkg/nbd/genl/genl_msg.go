package genl

import (
	"encoding/binary"
	"sync/atomic"
)

// seqno is the monotonically increasing netlink sequence number.
var seqno atomic.Uint32

// Generic netlink / genetlink ctrl constants (include/uapi/linux/genetlink.h).
const (
	genlIDCtrl  = 16 // GENL_ID_CTRL == NLMSG_MIN_TYPE
	genlHdrLen  = 4  // struct genlmsghdr
	nlmsgHdrLen = 16 // struct nlmsghdr

	nlmFRequest = 1 // NLM_F_REQUEST
	nlmFAck     = 4 // NLM_F_ACK

	nlmsgError = 2 // NLMSG_ERROR (NLMSG_OVERRUN=1, NLMSG_ERROR=2, NLMSG_DONE=3)
	nlmsgDone  = 3 // NLMSG_DONE

	ctrlCmdGetFamily = 3 // CTRL_CMD_GETFAMILY
	ctrlCmdNewFamily = 1 // CTRL_CMD_NEWFAMILY

	ctrlAttrFamilyID   = 1 // CTRL_ATTR_FAMILY_ID
	ctrlAttrFamilyName = 2 // CTRL_ATTR_FAMILY_NAME

	// NLA_F_NESTED flag (bit 15 of the nla_type field).
	nlaFNested = 1 << 15
)

// NBD netlink family (include/uapi/linux/nbd-netlink.h).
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

// parsedMsg is a decoded netlink message.
type parsedMsg struct {
	nlmsgType  uint16
	nlmsgFlags uint16
	genlCmd    uint8
	attrs      []parsedAttr
}

// parsedAttr is a decoded netlink attribute. The type has the NLA_F_* flag
// bits masked off; nested-ness is recovered by comparing against the base
// type value.
type parsedAttr struct {
	typ  uint16
	data []byte
}

// buildConnectMsg assembles a complete NBD_CMD_CONNECT netlink message for
// the given family id and config. It returns the message bytes and the
// offset just past the last attribute (the total message length). The
// nlmsghdr/genlmsghdr headers are filled in by finalizeMsg.
func buildConnectMsg(fam uint16, cfg ConnectConfig) ([]byte, int) {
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
		off = putNLA(msg, off, nbdAttrBackendIdentifier, []byte(cfg.BackendID))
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
	return msg, off
}

// buildDisconnectMsg assembles a complete NBD_CMD_DISCONNECT netlink message
// for the given family id and device index.
func buildDisconnectMsg(fam uint16, index int) []byte {
	msg := make([]byte, nlmsgHdrLen+genlHdrLen+4+4+64)
	off := nlmsgHdrLen + genlHdrLen
	off = putNLAU32(msg, off, nbdAttrIndex, uint32(index))
	finalizeMsg(msg, off, fam, nbdCmdDisconnect, nbdGenlVersion)
	return msg[:off]
}

// parseConnectMsg decodes the nlmsghdr, genlmsghdr and attributes of a
// netlink message produced by buildConnectMsg/buildDisconnectMsg.
func parseConnectMsg(msg []byte) parsedMsg {
	m := parsedMsg{
		nlmsgType:  binary.LittleEndian.Uint16(msg[4:6]),
		nlmsgFlags: binary.LittleEndian.Uint16(msg[6:8]),
	}
	if len(msg) >= nlmsgHdrLen+genlHdrLen {
		m.genlCmd = msg[nlmsgHdrLen]
	}
	m.attrs = parseAttrs(msg[nlmsgHdrLen+genlHdrLen:])
	return m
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

// parseAttrs decodes a sequence of netlink attributes from b. Each
// attribute's data is copied out of b so the result is independent of the
// source buffer — the caller may reuse or overwrite b after this returns
// (e.g. the shared recv buffer in request() is reused for the next
// Recvfrom, which would otherwise corrupt the slices).
func parseAttrs(b []byte) []parsedAttr {
	var out []parsedAttr
	for off := 0; off+4 <= len(b); {
		length := int(binary.LittleEndian.Uint16(b[off : off+2]))
		typ := binary.LittleEndian.Uint16(b[off+2 : off+4])
		if length < 4 || off+length > len(b) {
			break
		}
		data := make([]byte, length-4)
		copy(data, b[off+4:off+length])
		out = append(out, parsedAttr{typ: typ & 0x3fff, data: data})
		off += align4(length)
	}
	return out
}

// putNLA appends a raw nlattr with the given type and payload. The nla_len
// is 4-byte aligned (NLA_ALIGN) as the kernel requires; the payload is
// zero-padded to the boundary.
func putNLA(msg []byte, off int, typ uint16, payload []byte) int {
	off = putNLAHeader(msg, off, typ)
	copy(msg[off:], payload)
	off += len(payload)
	finishNLA(msg, off-len(payload)-4, align4(off))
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
	finishNLA(msg, off-4, off+8)
	return off + 8
}

func align4(n int) int { return (n + 3) &^ 3 }

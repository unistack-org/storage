package genl

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"testing"
)

// TestBuildConnectMsgRoundTrip builds a full NBD_CMD_CONNECT message with
// every field populated, parses it back, and verifies each attribute.
func TestBuildConnectMsgRoundTrip(t *testing.T) {
	cfg := ConnectConfig{
		Index:           3,
		SizeBytes:       1 << 30, // 1 GiB
		BlockSizeBytes:  4096,
		ServerFlags:     FlagHasFlags | FlagCanMultiConn | FlagSendFlush | FlagSendFUA | FlagSendCache,
		ClientFlags:     CFlagDisconnectOnClose,
		Timeout:         30,
		DeadConnTimeout: 60,
		BackendID:       "test-export",
		SocketFDs:       []int{7, 8},
	}

	msg, off := buildConnectMsg(0x100, cfg)

	// The message length in the nlmsghdr must match the assembled length.
	if got := binary.LittleEndian.Uint32(msg[0:4]); got != uint32(off) {
		t.Fatalf("nlmsg len = %d, want %d", got, off)
	}
	// nlmsg_type must be the family id.
	if got := binary.LittleEndian.Uint16(msg[4:6]); got != 0x100 {
		t.Fatalf("nlmsg_type = 0x%x, want 0x100", got)
	}
	// Flags must be NLM_F_REQUEST|NLM_F_ACK.
	if got := binary.LittleEndian.Uint16(msg[6:8]); got != nlmFRequest|nlmFAck {
		t.Fatalf("nlmsg_flags = 0x%x, want 0x%x", got, nlmFRequest|nlmFAck)
	}
	// genl cmd must be NBD_CMD_CONNECT, version 1.
	if got := msg[nlmsgHdrLen]; got != nbdCmdConnect {
		t.Fatalf("genl cmd = %d, want %d", got, nbdCmdConnect)
	}
	if got := msg[nlmsgHdrLen+1]; got != nbdGenlVersion {
		t.Fatalf("genl version = %d, want %d", got, nbdGenlVersion)
	}

	m := parseConnectMsg(msg)
	if m.genlCmd != nbdCmdConnect {
		t.Fatalf("parsed genlCmd = %d, want %d", m.genlCmd, nbdCmdConnect)
	}

	// Collect attrs by type.
	var (
		index, size, block, srvFlags, cliFlags, timeout, deadTimeout uint64
		backendID                                                    string
		sockets                                                      []int
		found                                                        = map[uint16]bool{}
	)
	for _, a := range m.attrs {
		switch a.typ {
		case nbdAttrIndex:
			index = uint64(binary.LittleEndian.Uint32(a.data))
			found[nbdAttrIndex] = true
		case nbdAttrSizeBytes:
			size = binary.LittleEndian.Uint64(a.data)
			found[nbdAttrSizeBytes] = true
		case nbdAttrBlockSizeBytes:
			block = binary.LittleEndian.Uint64(a.data)
			found[nbdAttrBlockSizeBytes] = true
		case nbdAttrServerFlags:
			srvFlags = binary.LittleEndian.Uint64(a.data)
			found[nbdAttrServerFlags] = true
		case nbdAttrClientFlags:
			cliFlags = binary.LittleEndian.Uint64(a.data)
			found[nbdAttrClientFlags] = true
		case nbdAttrTimeout:
			timeout = binary.LittleEndian.Uint64(a.data)
			found[nbdAttrTimeout] = true
		case nbdAttrDeadConnTimeout:
			deadTimeout = binary.LittleEndian.Uint64(a.data)
			found[nbdAttrDeadConnTimeout] = true
		case nbdAttrBackendIdentifier:
			// Netlink string attrs are NUL-terminated; the payload is
			// padded to a 4-byte boundary, so strip trailing NULs.
			backendID = string(bytes.TrimRight(a.data, "\x00"))
			found[nbdAttrBackendIdentifier] = true
		case nbdAttrSockets:
			// Parse the nested SOCKETS -> SOCK_ITEM -> SOCK_FD.
			for _, item := range parseAttrs(a.data) {
				if item.typ != nbdSockItem {
					continue
				}
				for _, fdAttr := range parseAttrs(item.data) {
					if fdAttr.typ == nbdSockFD {
						sockets = append(sockets, int(binary.LittleEndian.Uint32(fdAttr.data)))
					}
				}
			}
			found[nbdAttrSockets] = true
		}
	}

	// Verify every expected attribute is present.
	for _, typ := range []uint16{
		nbdAttrIndex, nbdAttrSizeBytes, nbdAttrBlockSizeBytes,
		nbdAttrServerFlags, nbdAttrClientFlags, nbdAttrTimeout,
		nbdAttrDeadConnTimeout, nbdAttrBackendIdentifier, nbdAttrSockets,
	} {
		if !found[typ] {
			t.Errorf("attribute %d missing", typ)
		}
	}

	// Verify values.
	if index != 3 {
		t.Errorf("index = %d, want 3", index)
	}
	if size != 1<<30 {
		t.Errorf("size = %d, want %d", size, 1<<30)
	}
	if block != 4096 {
		t.Errorf("block = %d, want 4096", block)
	}
	if srvFlags != cfg.ServerFlags {
		t.Errorf("serverFlags = 0x%x, want 0x%x", srvFlags, cfg.ServerFlags)
	}
	if cliFlags != cfg.ClientFlags {
		t.Errorf("clientFlags = 0x%x, want 0x%x", cliFlags, cfg.ClientFlags)
	}
	if timeout != 30 {
		t.Errorf("timeout = %d, want 30", timeout)
	}
	if deadTimeout != 60 {
		t.Errorf("deadTimeout = %d, want 60", deadTimeout)
	}
	if backendID != "test-export" {
		t.Errorf("backendID = %q, want %q", backendID, "test-export")
	}
	if len(sockets) != 2 || sockets[0] != 7 || sockets[1] != 8 {
		t.Errorf("sockets = %v, want [7 8]", sockets)
	}
}

// TestBuildConnectMsgMinimal builds a minimal NBD_CMD_CONNECT (only the
// required fields) and verifies the optional attributes are absent.
func TestBuildConnectMsgMinimal(t *testing.T) {
	cfg := ConnectConfig{
		Index:       -1, // kernel picks
		SizeBytes:   4096,
		ServerFlags: FlagHasFlags | FlagCanMultiConn,
		ClientFlags: 0,
		SocketFDs:   []int{42},
	}

	msg, off := buildConnectMsg(0x100, cfg)
	m := parseConnectMsg(msg)

	var (
		size     uint64
		srvFlags uint64
		sockets  []int
	)
	for _, a := range m.attrs {
		switch a.typ {
		case nbdAttrSizeBytes:
			size = binary.LittleEndian.Uint64(a.data)
		case nbdAttrServerFlags:
			srvFlags = binary.LittleEndian.Uint64(a.data)
		case nbdAttrSockets:
			for _, item := range parseAttrs(a.data) {
				if item.typ != nbdSockItem {
					continue
				}
				for _, fdAttr := range parseAttrs(item.data) {
					if fdAttr.typ == nbdSockFD {
						sockets = append(sockets, int(binary.LittleEndian.Uint32(fdAttr.data)))
					}
				}
			}
		}
	}

	if size != 4096 {
		t.Errorf("size = %d, want 4096", size)
	}
	if srvFlags != cfg.ServerFlags {
		t.Errorf("serverFlags = 0x%x, want 0x%x", srvFlags, cfg.ServerFlags)
	}
	if len(sockets) != 1 || sockets[0] != 42 {
		t.Errorf("sockets = %v, want [42]", sockets)
	}

	// Optional attributes must be absent.
	for _, a := range m.attrs {
		switch a.typ {
		case nbdAttrIndex, nbdAttrBlockSizeBytes, nbdAttrTimeout,
			nbdAttrDeadConnTimeout, nbdAttrBackendIdentifier:
			t.Errorf("optional attribute %d should be absent", a.typ)
		}
	}
	_ = off
}

// TestPutNLAPadding verifies that putNLA emits a 4-byte aligned nla_len,
// as the kernel requires (an unpadded nla_len is rejected with -EINVAL).
func TestPutNLAPadding(t *testing.T) {
	// "nbd" is 3 bytes; the attr must be padded to nla_len=8 (4 hdr + 3 + 1 pad).
	msg := make([]byte, 64)
	off := putNLA(msg, 0, ctrlAttrFamilyName, []byte("nbd"))
	if got := binary.LittleEndian.Uint16(msg[0:2]); got != 8 {
		t.Fatalf("nla_len = %d, want 8 (4-byte aligned)", got)
	}
	if got := binary.LittleEndian.Uint16(msg[2:4]); got != ctrlAttrFamilyName {
		t.Fatalf("nla_type = %d, want %d", got, ctrlAttrFamilyName)
	}
	if string(msg[4:7]) != "nbd" {
		t.Fatalf("payload = %q, want %q", msg[4:7], "nbd")
	}
	if msg[7] != 0 {
		t.Fatalf("pad byte = %d, want 0", msg[7])
	}
	if off != 8 {
		t.Fatalf("next offset = %d, want 8", off)
	}

	// A 4-byte payload needs no padding: nla_len=8.
	off = putNLA(msg, 0, ctrlAttrFamilyName, []byte("abcd"))
	if got := binary.LittleEndian.Uint16(msg[0:2]); got != 8 {
		t.Fatalf("nla_len = %d, want 8", got)
	}
	if off != 8 {
		t.Fatalf("next offset = %d, want 8", off)
	}

	// A 5-byte payload pads to nla_len=12.
	off = putNLA(msg, 0, ctrlAttrFamilyName, []byte("abcde"))
	if got := binary.LittleEndian.Uint16(msg[0:2]); got != 12 {
		t.Fatalf("nla_len = %d, want 12", got)
	}
	if off != 12 {
		t.Fatalf("next offset = %d, want 12", off)
	}
}

// TestParseAttrsRealGetFamilyResponse feeds the exact 180-byte kernel
// CTRL_CMD_GETFAMILY reply captured from the unibench journal through
// parseAttrs and asserts that FAMILY_NAME and FAMILY_ID are decoded
// correctly. This is the regression test for the "familyID(nbd)=0" bug.
func TestParseAttrsRealGetFamilyResponse(t *testing.T) {
	// Real kernel response (truncated to the first 5 flat attributes; the
	// nested OPS and MCAST_GROUPS attributes are omitted — they are not
	// needed to verify the family id lookup).
	hexStr := "b400000010000000010000002b483200" + // nlmsghdr (len=180, type=16, flags=0)
		"01020000" + // genlmsghdr (cmd=1 NEWFAMILY, version=2)
		"080002006e626400" + // attr1: FAMILY_NAME = "nbd\0"
		"060001002d000000" + // attr2: FAMILY_ID   = 0x2d = 45
		"0800030001000000" + // attr3: VERSION     = 1
		"0800040000000000" + // attr4: HDRSIZE     = 0
		"080005000a000000" // attr5: MAXATTR     = 10

	buf, err := hex.DecodeString(hexStr)
	if err != nil {
		t.Fatalf("hex decode: %v", err)
	}

	// Attributes begin after nlmsghdr (16) + genlmsghdr (4) = offset 20.
	attrs := parseAttrs(buf[nlmsgHdrLen+genlHdrLen:])

	var (
		familyName         string
		familyID           uint16
		foundName, foundID bool
	)
	for _, a := range attrs {
		switch a.typ {
		case ctrlAttrFamilyName:
			familyName = string(bytes.TrimRight(a.data, "\x00"))
			foundName = true
		case ctrlAttrFamilyID:
			if len(a.data) >= 2 {
				familyID = binary.LittleEndian.Uint16(a.data)
			}
			foundID = true
		}
	}

	if !foundName {
		t.Fatal("FAMILY_NAME attribute not found")
	}
	if !foundID {
		t.Fatal("FAMILY_ID attribute not found")
	}
	if familyName != "nbd" {
		t.Errorf("familyName = %q, want %q", familyName, "nbd")
	}
	if familyID != 45 {
		t.Errorf("familyID = %d, want 45 (0x2d)", familyID)
	}
}

// TestParseAttrsBufferReuse reproduces the request() recv-buffer scenario:
// parseAttrs is called on a shared buffer, then the next Recvfrom overwrites
// the start of the buffer with a shorter NLMSG_ERROR. The parsed attribute
// data must survive — pre-fix, parseAttrs returned slices aliasing the
// buffer, so the overwrite corrupted FAMILY_NAME and FAMILY_ID (the "nbd"
// family id read as 0).
func TestParseAttrsBufferReuse(t *testing.T) {
	// The real 180-byte kernel GETFAMILY reply (first 5 flat attributes).
	hexStr := "b400000010000000010000002b483200" +
		"01020000" +
		"080002006e626400" + // attr1: FAMILY_NAME = "nbd\0"
		"060001002d000000" + // attr2: FAMILY_ID   = 45
		"0800030001000000" + // attr3: VERSION     = 1
		"0800040000000000" + // attr4: HDRSIZE     = 0
		"080005000a000000" // attr5: MAXATTR     = 10
	resp, err := hex.DecodeString(hexStr)
	if err != nil {
		t.Fatalf("hex decode: %v", err)
	}

	// The 36-byte NLMSG_ERROR (error=0 ACK) that the kernel sends right
	// after the GETFAMILY reply, captured from the unibench journal.
	errHex := "2400000002000001010000005502250000000000" +
		"1c000000100005000100000000000000"
	errMsg, err := hex.DecodeString(errHex)
	if err != nil {
		t.Fatalf("hex decode: %v", err)
	}

	// Shared 64KB recv buffer, as in request().
	buf := make([]byte, 1<<16)
	copy(buf, resp)

	attrs := parseAttrs(buf[nlmsgHdrLen+genlHdrLen:])

	// Simulate the next Recvfrom overwriting the start of the buffer.
	copy(buf, errMsg)

	var (
		familyName string
		familyID   uint16
	)
	for _, a := range attrs {
		switch a.typ {
		case ctrlAttrFamilyName:
			familyName = string(bytes.TrimRight(a.data, "\x00"))
		case ctrlAttrFamilyID:
			if len(a.data) >= 2 {
				familyID = binary.LittleEndian.Uint16(a.data)
			}
		}
	}

	if familyName != "nbd" {
		t.Errorf("familyName = %q, want %q (buffer reuse corrupted it)", familyName, "nbd")
	}
	if familyID != 45 {
		t.Errorf("familyID = %d, want 45 (buffer reuse corrupted it)", familyID)
	}
}

// TestBuildDisconnectMsg builds an NBD_CMD_DISCONNECT and verifies the
// index attribute and command.
func TestBuildDisconnectMsg(t *testing.T) {
	msg := buildDisconnectMsg(0x100, 5)

	if got := binary.LittleEndian.Uint16(msg[4:6]); got != 0x100 {
		t.Fatalf("nlmsg_type = 0x%x, want 0x100", got)
	}
	if got := msg[nlmsgHdrLen]; got != nbdCmdDisconnect {
		t.Fatalf("genl cmd = %d, want %d", got, nbdCmdDisconnect)
	}

	m := parseConnectMsg(msg)
	if m.genlCmd != nbdCmdDisconnect {
		t.Fatalf("parsed genlCmd = %d, want %d", m.genlCmd, nbdCmdDisconnect)
	}
	for _, a := range m.attrs {
		if a.typ == nbdAttrIndex {
			if got := binary.LittleEndian.Uint32(a.data); got != 5 {
				t.Errorf("index = %d, want 5", got)
			}
			return
		}
	}
	t.Error("NBD_ATTR_INDEX missing")
}

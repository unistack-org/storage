//go:build linux

package genl

import (
	"encoding/binary"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

const (
	afNetlink   = unix.AF_NETLINK
	sockRaw     = unix.SOCK_RAW
	netlinkGenl = unix.NETLINK_GENERIC
)

// Client is a handle to a generic netlink socket.
type Client struct {
	fd int
}

// NewClient opens a NETLINK_GENERIC socket and binds it. A receive timeout is
// set so a request that the kernel never answers (e.g. a malformed message
// that is silently dropped) cannot hang the caller in Recvfrom forever.
func NewClient() (*Client, error) {
	fd, err := unix.Socket(afNetlink, sockRaw, netlinkGenl)
	if err != nil {
		return nil, fmt.Errorf("genl: socket: %w", err)
	}
	if err := unix.Bind(fd, &unix.SockaddrNetlink{Family: afNetlink, Pid: 0}); err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("genl: bind: %w", err)
	}
	tv := unix.Timeval{Sec: 10}
	if err := unix.SetsockoptTimeval(fd, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &tv); err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("genl: setsockopt: %w", err)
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
	// The nla_type field carries the attribute ID (CTRL_ATTR_FAMILY_NAME),
	// not the data type — the kernel looks the family up by this id.
	off = putNLA(msg, off, ctrlAttrFamilyName, []byte(name))
	finalizeMsg(msg, off, genlIDCtrl, ctrlCmdGetFamily, 1)

	reply, err := c.request(msg[:off])
	if err != nil {
		return 0, err
	}
	if dbg, _ := os.LookupEnv("NBD_GENL_DEBUG"); dbg != "" {
		for i, m := range reply {
			fmt.Fprintf(os.Stderr, "genl: familyID reply[%d] type=%d cmd=%d attrs=%d\n", i, m.nlmsgType, m.genlCmd, len(m.attrs))
			for _, a := range m.attrs {
				fmt.Fprintf(os.Stderr, "genl:   attr typ=%d len=%d data=%x\n", a.typ, len(a.data), a.data)
			}
		}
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
	if dbg, _ := os.LookupEnv("NBD_GENL_DEBUG"); dbg != "" {
		fmt.Fprintf(os.Stderr, "genl: familyID(%q) = %d\n", nbdFamilyName, fam)
	}

	msg, off := buildConnectMsg(fam, cfg)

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
	msg := buildDisconnectMsg(fam, index)
	_, err = c.request(msg)
	return err
}

// request sends a netlink message and collects the reply, returning an error
// if the kernel sent NLMSG_ERROR with a non-zero errno.
func (c *Client) request(msg []byte) ([]parsedMsg, error) {
	if dbg, _ := os.LookupEnv("NBD_GENL_DEBUG"); dbg != "" {
		fmt.Fprintf(os.Stderr, "genl: send %d bytes: %x\n", len(msg), msg)
	}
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
			if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
				// SO_RCVTIMEO expired: the kernel never answered.
				return nil, fmt.Errorf("genl: recv: timeout waiting for reply")
			}
			return nil, fmt.Errorf("genl: recv: %w", err)
		}
		if n < nlmsgHdrLen {
			break
		}
		if dbg, _ := os.LookupEnv("NBD_GENL_DEBUG"); dbg != "" {
			fmt.Fprintf(os.Stderr, "genl: recv %d bytes: %x\n", n, buf[:n])
		}
		for off := 0; off+nlmsgHdrLen <= n; {
			h := buf[off : off+nlmsgHdrLen]
			length := int(binary.LittleEndian.Uint32(h[0:4]))
			if length < nlmsgHdrLen || off+length > n {
				break
			}
			nlmsgType := binary.LittleEndian.Uint16(h[4:6])
			attrStart := off + nlmsgHdrLen
			var genlCmd uint8
			// genlmsghdr sits right after nlmsghdr for genl families; the
			// attributes begin after it, so skip those 4 bytes when parsing.
			if nlmsgType >= genlIDCtrl && length >= nlmsgHdrLen+genlHdrLen {
				genlCmd = buf[off+nlmsgHdrLen]
				attrStart += genlHdrLen
			}
			m := parsedMsg{
				nlmsgType:  nlmsgType,
				nlmsgFlags: binary.LittleEndian.Uint16(h[6:8]),
				genlCmd:    genlCmd,
				attrs:      parseAttrs(buf[attrStart : off+length]),
			}
			if m.nlmsgType == nlmsgError {
				// nlmsgerr: int error; struct nlmsghdr msg.
				if length >= nlmsgHdrLen+4 {
					e := int32(binary.LittleEndian.Uint32(buf[off+nlmsgHdrLen : off+nlmsgHdrLen+4]))
					if e != 0 {
						return nil, fmt.Errorf("genl: kernel error %d", e)
					}
				}
				// e == 0 is the NLM_F_ACK success reply. It is the last
				// message the kernel sends for a request, so return the
				// data replies collected so far. (A bare `break` here would
				// only exit the inner loop and block the outer one in
				// Recvfrom forever.)
				return out, nil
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

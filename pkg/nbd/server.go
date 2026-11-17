package nbd

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Export is one named NBD export: a backend plus its access flags.
type Export struct {
	Name     string
	Backend  Backend
	ReadOnly bool

	// conns counts transmissions currently using this export; it backs
	// the "refuse to remove a busy export" rule the admin API relies
	// on (an export in use by a running VM must not disappear).
	conns int
}

// ExportInfo is a read-only snapshot of one export's registration.
type ExportInfo struct {
	Name     string `json:"name"`
	ReadOnly bool   `json:"read_only"`
	Size     uint64 `json:"size"`
	Conns    int    `json:"conns"`
}

// ServerOptions configures a Server.
type ServerOptions struct {
	// MaxConnection is the number of concurrent client connections.
	// Zero means unlimited.
	MaxConnections int
	// Logger receives operational messages; nil disables logging.
	Logger *log.Logger
	// EnableTrim / EnableWriteZeroes advertise (and accept) TRIM and
	// WRITE_ZEROES. Disable on platforms where hole punching is absent
	// (e.g. the darwin dev host) so clients never send those commands.
	EnableTrim        bool
	EnableWriteZeroes bool
	// MaxReadWorkers bounds how many backend operations (reads, writes,
	// trims, zeroes) may run concurrently per connection. Replies are
	// matched by handle (structured or simple), so the server answers
	// requests out of order and a slow read no longer blocks the next
	// request on the same connection. Zero means the default (32).
	MaxReadWorkers int
	// SerialSimpleReplies keeps clients that did not negotiate
	// structured replies on the legacy one-request-at-a-time loop
	// (escape hatch for a client that assumes in-order simple replies;
	// the kernel nbd driver does not).
	SerialSimpleReplies bool
	// TLSServerConfig enables NBD_OPT_START_TLS: when set, clients may
	// upgrade the connection to TLS during option negotiation. Nil
	// (default) replies NBD_REP_ERR_POLICY to START_TLS. The daemon
	// passes the same material it uses for the REST/gRPC planes
	// (pkg/tlsconf), so mutual TLS applies on the NBD port too.
	TLSServerConfig *tls.Config
}

// Server is a concurrent NBD server serving a set of named exports over
// TCP. It implements the fixed-newstyle handshake, NBD_OPT_GO (with
// INFO/LIST/ABORT), structured replies, and the READ/WRITE/FLUSH/TRIM/
// WRITE_ZEROES transmission commands.
type Server struct {
	mu      sync.RWMutex
	exports map[string]*Export
	conns   map[net.Conn]struct{}
	opts    ServerOptions
	ln      net.Listener
	lns     []net.Listener
	wg      sync.WaitGroup
	closing bool
}

// NewServer creates a server for the given exports.
func NewServer(exports []*Export, opts ServerOptions) *Server {
	s := &Server{exports: map[string]*Export{}, conns: map[net.Conn]struct{}{}, opts: opts}
	for _, e := range exports {
		s.exports[e.Name] = e
	}
	return s
}

// AddExport registers (or replaces) an export at runtime.
func (s *Server) AddExport(e *Export) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.exports[e.Name] = e
}

// ErrExportBusy reports a RemoveExport of an export with live
// transmissions.
var ErrExportBusy = errors.New("nbd: export in use")

// RemoveExport unregisters an export. It refuses (ErrExportBusy) while
// a client is transmitting on it: closing the registration under a
// running VM would leave the guest's NBD connection pointed at a
// backend the caller believes is gone. An existing transmission keeps
// its resolved backend, so removal only gates new handshakes; the
// busy check is what makes "remove" mean "nobody can use it again".
func (s *Server) RemoveExport(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.exports[name]
	if !ok {
		return fmt.Errorf("nbd: export %q not found", name)
	}
	if e.conns > 0 {
		return ErrExportBusy
	}
	delete(s.exports, name)
	return nil
}

// ListExports returns one info row per registered export.
func (s *Server) ListExports() []ExportInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]ExportInfo, 0, len(s.exports))
	for _, e := range s.exports {
		out = append(out, ExportInfo{Name: e.Name, ReadOnly: e.ReadOnly, Size: e.Backend.Size(), Conns: e.conns})
	}
	return out
}

// getExport looks up an export by name.
func (s *Server) getExport(name string) (*Export, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.exports[name]
	return e, ok
}

// listExports returns export names.
func (s *Server) listExports() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	names := make([]string, 0, len(s.exports))
	for n := range s.exports {
		names = append(names, n)
	}
	return names
}

func (s *Server) logf(format string, args ...any) {
	if s.opts.Logger != nil {
		s.opts.Logger.Printf(format, args...)
	}
}

// Serve accepts connections on ln until Close is called.
func (s *Server) Serve(ln net.Listener) error {
	return s.ServeListeners([]net.Listener{ln})
}

// ServeListeners accepts on every listener, one goroutine each: with
// SO_REUSEPORT sockets (sdsnet.ListenReusePort) the kernel spreads
// connections over them by a flow hash, removing the single accept
// queue and its lock — and letting each pinned worker group accept on
// its own NUMA node. It returns nil when the server is closed and all
// accept loops are done; the first non-closure accept error is kept.
func (s *Server) ServeListeners(lns []net.Listener) error {
	s.mu.Lock()
	if s.ln != nil {
		s.mu.Unlock()
		return errors.New("nbd: server already serving")
	}
	s.ln = lns[0]
	s.lns = lns
	s.mu.Unlock()

	var wg sync.WaitGroup
	var errOnce sync.Once
	var firstErr error
	for _, ln := range lns {
		wg.Add(1)
		go func(ln net.Listener) {
			defer wg.Done()
			if err := s.acceptLoop(ln); err != nil {
				errOnce.Do(func() { firstErr = err })
			}
		}(ln)
	}
	wg.Wait()
	return firstErr
}

// acceptLoop is the per-listener accept loop of ServeListeners.
func (s *Server) acceptLoop(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.RLock()
			closing := s.closing
			s.mu.RUnlock()
			if closing {
				return nil
			}
			return err
		}
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			conn.Close()
			return nil
		}
		n := len(s.conns)
		s.mu.Unlock()
		if s.opts.MaxConnections > 0 && n >= s.opts.MaxConnections {
			s.logf("nbd: refusing %s: connection limit reached", conn.RemoteAddr())
			conn.Close()
			continue
		}
		s.mu.Lock()
		s.conns[conn] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handleConn(conn)
			s.mu.Lock()
			delete(s.conns, conn)
			s.mu.Unlock()
		}()
	}
}

// Shutdown stops accepting new connections and lets in-flight
// transmissions finish: established connections are NOT cut — clients
// (kernel nbd, qemu) keep working until the deadline, after which all
// remaining connections are force-closed. Callers should SIGTERM
// consumers (VMs) first: the NBD protocol has no drain verb, so the
// deadline is the polite good-bye. Close remains the immediate path.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.closing = true
	var lnErr error
	for _, ln := range s.lns {
		if e := ln.Close(); e != nil && lnErr == nil {
			lnErr = e
		}
	}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return lnErr
	case <-ctx.Done():
		s.mu.Lock()
		var errs []error
		for c := range s.conns {
			if cerr := c.Close(); cerr != nil {
				errs = append(errs, cerr)
			}
		}
		s.mu.Unlock()
		<-done
		if len(errs) > 0 {
			return errs[0]
		}
		return ctx.Err()
	}
}

// Close stops accepting, force-closes active connections and the listener.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.closing = true
	var errs []error
	for _, ln := range s.lns {
		errs = append(errs, ln.Close())
	}
	for c := range s.conns {
		errs = append(errs, c.Close())
	}
	s.mu.Unlock()
	s.wg.Wait()
	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

// connState is per-connection protocol state.
type connState struct {
	conn       net.Conn
	br         *bufio.Reader
	bw         *bufio.Writer
	noZeroes   bool
	structured bool // NBD_OPT_STRUCTURED_REPLY negotiated
	multiCon   bool // CAN_MULTI_CONN advertised
	tlsOn      bool // NBD_OPT_START_TLS completed
	// metaCtxs lists the metadata contexts selected with
	// NBD_OPT_SET_META_CONTEXT for this connection (by position: the
	// context ID a client sees is its index). Only base:allocation is
	// ever selectable, so the slice is empty or one element.
	metaCtxs []string
	// metaExport is the export name the current metaCtxs selection
	// belongs to; BLOCK_STATUS is only legal when it matches the
	// export used to enter transmission.
	metaExport string
	readOnly   bool
	backend    Backend
	// size is the cached export size for range checks. It is atomic
	// because an online grow (backend.Size() growing under a live
	// transmission, e.g. a volume resized via unistorctl) must be
	// served without a reconnect: checkRange refreshes the cache only
	// when a request falls outside it, so the hot path stays a plain
	// load. Shrinking an export under a live client is unsafe (the
	// guest is not notified) and requires a reconnect.
	size     atomic.Uint64
	shutdown bool
	// ioBuf is the connection's single reusable I/O buffer. The
	// transmission loop is sequential per connection, so no pool is
	// needed: growing this slice on demand and never releasing it
	// makes the warm data path allocation-free (a sync.Pool Put of a
	// []byte allocates via interface boxing; this does not).
	ioBuf []byte
	// reqHdrBuf and scratch are per-connection preallocated wire buffers.
	// Stack arrays handed to bufio/io.Writer calls escape to the heap,
	// which would cost one allocation per request; these fields are
	// allocated once per connection and reused on the hot path.
	reqHdrBuf [28]byte
	scratch   [32]byte // largest header we emit: 20B chunk hdr + 8B offset

	// exp is the export whose backend this connection transmits (nil
	// until enterTransmission); the server keeps a per-export
	// transmission count on it (RemoveExport refuses to unregister a
	// busy export).
	exp *Export

	// --- pipelined mode (structured replies only) ---
	// With structured replies the spec allows replying out of order
	// (replies are matched by handle), so requests are dispatched to
	// worker goroutines bounded by sem. The transmission loop keeps
	// exclusive use of br (it owns the read side of the wire, incl.
	// write payloads); workers only touch backend and, under replyMu, bw.
	sem      chan struct{}  // worker slots (backpressure)
	wg2      sync.WaitGroup // in-flight workers
	replyMu  sync.Mutex     // serialises bw writes from workers
	outstand int            // dispatched replies not yet written; guarded by replyMu
	wErr     error          // first wire write error; guarded by replyMu
	bufPool  sync.Pool      // per-request payload buffers (*[]byte)
	workers  int            // MaxReadWorkers for this connection
}

func (cs *connState) getBuf(n int) []byte {
	if cap(cs.ioBuf) >= n {
		return cs.ioBuf[:n]
	}
	cs.ioBuf = make([]byte, n)
	return cs.ioBuf
}

func (cs *connState) putBuf([]byte) {}

// defaultReadWorkers bounds per-connection backend concurrency when
// structured replies are negotiated and MaxReadWorkers is unset.
const defaultReadWorkers = 32

// getReqBuf takes an n-byte buffer from the connection pool. Pipelined
// workers each need their own buffer (the single ioBuf serves the
// sequential loop only). Pooling *[]byte keeps steady-state allocation
// near zero: boxing a []byte in an interface allocates, boxing a pointer
// to a reused slice header does not.
func (cs *connState) getReqBuf(n int) []byte {
	bp, _ := cs.bufPool.Get().(*[]byte)
	if bp == nil {
		bp = new([]byte)
	}
	if cap(*bp) < n {
		*bp = make([]byte, n)
	}
	return (*bp)[:n]
}

func (cs *connState) putReqBuf(b []byte) {
	b = b[:cap(b)]
	cs.bufPool.Put(&b)
}

// traceConn wraps a net.Conn with hex logging (SDS_NBD_TRACE=1).
type traceConn struct {
	net.Conn
}

func (t traceConn) Read(p []byte) (int, error) {
	n, err := t.Conn.Read(p)
	if n > 0 {
		log.Printf("TRACE %s RECV % x", t.Conn.RemoteAddr(), p[:n])
	}
	return n, err
}

func (t traceConn) Write(p []byte) (int, error) {
	n, err := t.Conn.Write(p)
	if n > 0 {
		b := p
		if n < len(b) {
			b = b[:n]
		}
		log.Printf("TRACE %s SEND % x", t.Conn.RemoteAddr(), b)
	}
	return n, err
}

func (s *Server) handleConn(conn net.Conn) {
	defer conn.Close()
	if os.Getenv("SDS_NBD_TRACE") == "1" {
		conn = traceConn{conn}
	}
	cs := &connState{
		conn: conn,
		br:   bufio.NewReaderSize(conn, 64*1024),
		bw:   bufio.NewWriterSize(conn, 128*1024),
	}
	// TCP_NODELAY matters for small sync-heavy I/O.
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	// A completed START_TLS aborts the current negotiation with
	// errTLSUpgraded and resets state; the client then redoes the whole
	// newstyle handshake over the encrypted connection. A second
	// START_TLS is refused (tlsOn), so at most one loop occurs.
	for {
		err := s.handshake(cs)
		if errors.Is(err, errTLSUpgraded) {
			s.logf("nbd: %s START_TLS completed; renegotiating over TLS", conn.RemoteAddr())
			continue
		}
		if err != nil {
			s.logf("nbd: handshake with %s failed: %v", conn.RemoteAddr(), err)
			return
		}
		break
	}
	if cs.exp != nil {
		defer func() {
			s.mu.Lock()
			cs.exp.conns--
			s.mu.Unlock()
		}()
	}
	s.logf("nbd: %s transmitting export (size=%d)", conn.RemoteAddr(), cs.size.Load())
	var err error
	if cs.structured || !s.opts.SerialSimpleReplies {
		// Replies are matched by handle in both reply modes — the NBD
		// spec allows simple replies out of order too, and the kernel
		// nbd driver (simple replies only) tags them per request — so
		// use the pipelined transmission loop: backend work runs on
		// worker goroutines instead of serialising behind each request.
		// The serial loop left a kernel-nbd client at queue depth 1
		// (QD128 fio: ~1.4k IOPS, every request queued behind the last).
		cs.workers = s.opts.MaxReadWorkers
		if cs.workers <= 0 {
			cs.workers = defaultReadWorkers
		}
		cs.sem = make(chan struct{}, cs.workers)
		err = s.transmissionPipelined(cs)
		cs.wg2.Wait()
		if err == nil {
			err = cs.wErr
		}
	} else {
		err = s.transmission(cs)
	}
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		s.logf("nbd: %s transmission ended: %v", conn.RemoteAddr(), err)
	}
}

// ServeConn serves a single pre-established connection in transmission mode
// with simple replies, skipping the NBD handshake. It is used by the netlink
// path (pkg/nbd/genl), where the kernel has already configured the device and
// speaks raw NBD over a socketpair end — there is no handshake to negotiate.
//
// The connection is closed when the transmission ends.
func (s *Server) ServeConn(conn net.Conn, exportName string) error {
	defer conn.Close()
	if os.Getenv("SDS_NBD_TRACE") == "1" {
		conn = traceConn{conn}
	}
	e, ok := s.getExport(exportName)
	if !ok {
		return fmt.Errorf("nbd: ServeConn: export %q not found", exportName)
	}
	cs := &connState{
		conn: conn,
		br:   bufio.NewReaderSize(conn, 64*1024),
		bw:   bufio.NewWriterSize(conn, 128*1024),
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	// Enter transmission directly: no handshake, simple replies.
	if err := s.enterTransmission(cs, e, false); err != nil {
		return err
	}
	defer func() {
		s.mu.Lock()
		cs.exp.conns--
		s.mu.Unlock()
	}()
	s.logf("nbd: %s serving export %q via pre-established conn (size=%d)",
		conn.RemoteAddr(), exportName, cs.size.Load())
	// The kernel netlink client tags requests per handle and benefits from
	// concurrent backend work, so always use the pipelined loop (the
	// !cs.structured branches emit simple replies).
	cs.workers = s.opts.MaxReadWorkers
	if cs.workers <= 0 {
		cs.workers = defaultReadWorkers
	}
	cs.sem = make(chan struct{}, cs.workers)
	err := s.transmissionPipelined(cs)
	cs.wg2.Wait()
	if err == nil {
		err = cs.wErr
	}
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		s.logf("nbd: %s ServeConn transmission ended: %v", conn.RemoteAddr(), err)
	}
	return err
}

// readn is a helper reading exactly len(p) bytes.
func (cs *connState) readn(p []byte) error {
	_, err := io.ReadFull(cs.br, p)
	return err
}

// handshake performs the new-style fixed handshake and options negotiation,
// ending with the connection in transmission phase (or an error).
func (s *Server) handshake(cs *connState) error {
	// Newstyle hello: u64 NBDMAGIC, u64 IHAVEOPT, u16 handshake flags.
	var b [18]byte
	binary.BigEndian.PutUint64(b[:8], nbdMagic)
	binary.BigEndian.PutUint64(b[8:16], ihaveoptMagic)
	binary.BigEndian.PutUint16(b[16:], handshakeFixedNewstyle|handshakeNoZeroes)
	if _, err := cs.bw.Write(b[:]); err != nil {
		return err
	}
	if err := cs.bw.Flush(); err != nil {
		return err
	}
	// Client flags (u32).
	if err := cs.readn(b[:4]); err != nil {
		return err
	}
	cf := binary.BigEndian.Uint32(b[:4])
	if cf & ^uint32(clientFixedNewstyle|clientNoZeroes) != 0 {
		return fmt.Errorf("unknown client flags 0x%x", cf)
	}
	cs.noZeroes = cf&clientNoZeroes != 0

	// Option loop. Each option request is: u64 IHAVEOPT, u32 option,
	// u32 length, data.
	var hdr [16]byte
	for {
		if err := cs.readn(hdr[:]); err != nil {
			return err
		}
		if binary.BigEndian.Uint64(hdr[:8]) != ihaveoptMagic {
			return fmt.Errorf("bad option magic 0x%x", binary.BigEndian.Uint64(hdr[:8]))
		}
		option := binary.BigEndian.Uint32(hdr[8:12])
		length := binary.BigEndian.Uint32(hdr[12:16])
		if length > 1<<20 {
			return fmt.Errorf("option length %d too large", length)
		}
		var data []byte
		if length > 0 {
			data = make([]byte, length)
			if err := cs.readn(data); err != nil {
				return err
			}
		}
		switch option {
		case optExportName:
			// Old-style option: no reply header, success reply is
			// size + transmission flags (+ 124 zero padding).
			e, ok := s.getExport(string(data))
			if !ok {
				// Spec: server MUST close the connection on refusal.
				return fmt.Errorf("export %q not found (EXPORT_NAME)", string(data))
			}
			if err := s.enterTransmission(cs, e, true); err != nil {
				return err
			}
			return nil
		case optInfo:
			name, infoTypes, err := parseGoRequest(data)
			if err != nil {
				if err := s.replyOptionErr(cs, optInfo, repErrInvalid, err.Error()); err != nil {
					return err
				}
				continue
			}
			if err := s.handleInfo(cs, optInfo, name, infoTypes); err != nil {
				return err
			}
		case optGo:
			e, infoTypes, ok := s.lookupGoExport(cs, data)
			if !ok {
				continue // error reply already sent
			}
			if err := s.handleInfo(cs, optGo, e.Name, infoTypes); err != nil {
				return err
			}
			if err := s.enterTransmission(cs, e, false); err != nil {
				return err
			}
			return nil
		case optList:
			if err := s.handleList(cs); err != nil {
				return err
			}
		case optAbort:
			if err := s.replyOption(cs, optAbort, repACK, nil); err != nil {
				return err
			}
			return errAborted
		case optStructuredReply:
			if length != 0 {
				if err := s.replyOptionErr(cs, option, repErrInvalid, "STRUCTURED_REPLY with data"); err != nil {
					return err
				}
				continue
			}
			if err := s.replyOption(cs, option, repACK, nil); err != nil {
				return err
			}
			cs.structured = true
		case optStartTLS:
			upgraded, err := s.handleStartTLS(cs, option, data)
			if err != nil {
				return err
			}
			if upgraded {
				return errTLSUpgraded
			}
		case optListMetaContext:
			if err := s.handleListMetaContext(cs, option, data); err != nil {
				return err
			}
		case optSetMetaContext:
			if err := s.handleSetMetaContext(cs, option, data); err != nil {
				return err
			}
		case optPeekExport:
			// Withdrawn PEEK_EXPORT extension: request is the raw
			// export name (no length prefix), reply like NBD_OPT_INFO
			// (NBD_REP_INFO INFO_EXPORT + ACK) and stay in options
			// mode. Answering is harmless and lets legacy clients
			// probe exports.
			name := string(data)
			if _, ok := s.getExport(name); !ok {
				if err := s.replyOptionErr(cs, option, repErrNotFound, fmt.Sprintf("export %q not found", name)); err != nil {
					return err
				}
				continue
			}
			if err := s.handleInfo(cs, option, name, nil); err != nil {
				return err
			}
		default:
			if err := s.replyOptionErr(cs, option, repErrUnsup, fmt.Sprintf("option %d", option)); err != nil {
				return err
			}
		}
	}
}

// lookupGoExport parses NBD_OPT_GO's length-prefixed export name.
func (s *Server) lookupGoExport(cs *connState, data []byte) (*Export, []uint16, bool) {
	name, infoRequests, err := parseGoRequest(data)
	if err != nil {
		s.replyOptionErr(cs, optGo, repErrInvalid, err.Error())
		return nil, nil, false
	}
	e, ok := s.getExport(name)
	if !ok {
		s.replyOptionErr(cs, optGo, repErrNotFound, fmt.Sprintf("export %q not found", name))
		return nil, nil, false
	}
	return e, infoRequests, true
}

// parseGoRequest parses OPT_GO/OPT_INFO request data:
// u32 export-name length, name, u16 info-request count, u16 types...
func parseGoRequest(data []byte) (name string, infoTypes []uint16, err error) {
	if len(data) < 4 {
		return "", nil, errors.New("short GO request")
	}
	nlen := int(binary.BigEndian.Uint32(data[:4]))
	if 4+nlen > len(data) {
		return "", nil, errors.New("short GO export name")
	}
	name = string(data[4 : 4+nlen])
	rest := data[4+nlen:]
	if len(rest) == 0 {
		return name, nil, nil
	}
	if len(rest) < 2 {
		return "", nil, errors.New("short GO info count")
	}
	cnt := int(binary.BigEndian.Uint16(rest[:2]))
	rest = rest[2:]
	if len(rest) < 2*cnt {
		return "", nil, errors.New("short GO info types")
	}
	for i := 0; i < cnt; i++ {
		infoTypes = append(infoTypes, binary.BigEndian.Uint16(rest[2*i:2*i+2]))
	}
	return name, infoTypes, nil
}

// handleInfo replies with NBD_REP_INFO(export) (+ optional name/desc/block-size)
// followed by NBD_REP_ACK; for OPT_GO the ACK is what moves to transmission.
func (s *Server) handleInfo(cs *connState, option uint32, name string, infoTypes []uint16) error {
	e, ok := s.getExport(name)
	if !ok {
		return s.replyOptionErr(cs, option, repErrNotFound, fmt.Sprintf("export %q not found", name))
	}
	flags := s.transmissionFlags(cs, e)
	// NBD_INFO_EXPORT (always, per spec).
	var info [12]byte
	binary.BigEndian.PutUint16(info[:2], infoExport)
	binary.BigEndian.PutUint64(info[2:10], e.Backend.Size())
	binary.BigEndian.PutUint16(info[10:], flags)
	if err := s.replyOptionInfo(cs, option, info[:]); err != nil {
		return err
	}
	want := func(t uint16) bool {
		for _, x := range infoTypes {
			if x == t {
				return true
			}
		}
		return false
	}
	if want(infoName) {
		payload := make([]byte, 2+len(name))
		binary.BigEndian.PutUint16(payload[:2], infoName)
		copy(payload[2:], name)
		if err := s.replyOptionInfo(cs, option, payload); err != nil {
			return err
		}
	}
	if want(infoBlockSize) {
		payload := make([]byte, 2+12)
		binary.BigEndian.PutUint16(payload[:2], infoBlockSize)
		binary.BigEndian.PutUint32(payload[2:6], 512)          // minimum block size
		binary.BigEndian.PutUint32(payload[6:10], 4096)        // preferred block size
		binary.BigEndian.PutUint32(payload[10:14], MaxPayload) // maximum payload
		if err := s.replyOptionInfo(cs, option, payload); err != nil {
			return err
		}
	}
	if want(infoDescription) {
		desc := "unistord"
		payload := make([]byte, 2+len(desc))
		binary.BigEndian.PutUint16(payload[:2], infoDescription)
		copy(payload[2:], desc)
		if err := s.replyOptionInfo(cs, option, payload); err != nil {
			return err
		}
	}
	return s.replyOption(cs, option, repACK, nil)
}

// handleList replies REP_SERVER per export + final ACK.
func (s *Server) handleList(cs *connState) error {
	for _, name := range s.listExports() {
		// payload: u32 name length + name
		p := make([]byte, 4+len(name))
		binary.BigEndian.PutUint32(p[:4], uint32(len(name)))
		copy(p[4:], name)
		if err := s.replyOption(cs, optList, repServer, p); err != nil {
			return err
		}
	}
	return s.replyOption(cs, optList, repACK, nil)
}

// replyOption writes an option-reply packet:
// u64 NBD_REP_MAGIC, u32 option, u32 reply type, u32 length, data.
func (s *Server) replyOption(cs *connState, option, typ uint32, data []byte) error {
	var hdr [20]byte
	binary.BigEndian.PutUint64(hdr[:8], repMagic)
	binary.BigEndian.PutUint32(hdr[8:12], option)
	binary.BigEndian.PutUint32(hdr[12:16], typ)
	binary.BigEndian.PutUint32(hdr[16:20], uint32(len(data)))
	if _, err := cs.bw.Write(hdr[:]); err != nil {
		return err
	}
	if len(data) > 0 {
		if _, err := cs.bw.Write(data); err != nil {
			return err
		}
	}
	return cs.bw.Flush()
}

// replyOptionInfo sends an NBD_REP_INFO packet. The packet's 32-bit length
// field already covers the info structure, so the payload (2-byte info type
// + info-specific fields) is the whole option-data with no extra prefix.
func (s *Server) replyOptionInfo(cs *connState, option uint32, payload []byte) error {
	return s.replyOption(cs, option, repInfo, payload)
}

func (s *Server) replyOptionErr(cs *connState, option, code uint32, msg string) error {
	return s.replyOption(cs, option, code, []byte(msg))
}

// transmissionFlags computes the u16 transmission flags for an export.
func (s *Server) transmissionFlags(cs *connState, e *Export) uint16 {
	flags := uint16(transmissionHasFlags | transmissionCanMultiConn)
	if e.ReadOnly {
		flags |= transmissionReadOnly
	} else {
		flags |= transmissionSendFlush
		flags |= transmissionSendFUA
	}
	if s.opts.EnableTrim && !e.ReadOnly {
		flags |= transmissionSendTrim
	}
	if s.opts.EnableWriteZeroes && !e.ReadOnly {
		flags |= transmissionSendWriteZeroes
	}
	// SEND_CACHE (deprecated in favour of SEND_FLUSH): we accept
	// NBD_CMD_CACHE as a no-op prefetch hint, so advertise it.
	flags |= transmissionSendCache
	if cs.structured {
		flags |= transmissionSendDF
	}
	return flags
}

// enterTransmission sends the final OPT_EXPORT_NAME reply when needed and
// stores export state on the connection.
func (s *Server) enterTransmission(cs *connState, e *Export, exportNameStyle bool) error {
	// Count this transmission against the export before replying:
	// RemoveExport refuses to unregister an export with live
	// transmissions, and the acquisition must be visible by the time
	// the client can issue requests. handleConn releases it on exit.
	if cs.exp == nil {
		s.mu.Lock()
		e.conns++
		s.mu.Unlock()
		cs.exp = e
	}
	if exportNameStyle {
		// Legacy reply: u64 size, u16 flags, 124 zero bytes (unless NO_ZEROES).
		var b [10]byte
		binary.BigEndian.PutUint64(b[:8], e.Backend.Size())
		binary.BigEndian.PutUint16(b[8:], s.transmissionFlags(cs, e))
		if _, err := cs.bw.Write(b[:]); err != nil {
			return err
		}
		if !cs.noZeroes {
			var pad [124]byte
			if _, err := cs.bw.Write(pad[:]); err != nil {
				return err
			}
		}
		if err := cs.bw.Flush(); err != nil {
			return err
		}
	}
	cs.backend = e.Backend
	cs.size.Store(e.Backend.Size())
	cs.readOnly = e.ReadOnly
	// Meta contexts are scoped to an export: a selection made for a
	// different export must not authorise BLOCK_STATUS on this one
	// (START_TLS also clears the selection, so TLS resets it too).
	if cs.metaExport != e.Name {
		cs.metaCtxs = nil
		cs.metaExport = ""
	}
	// Count this transmission against the export: RemoveExport refuses
	// to unregister an export with live transmissions. One reference
	// per connection (handleInfo may call us for the LIST probe, where
	// cs.exp is left nil below only when we get here via enterTrans).
	if cs.exp == nil {
		s.mu.Lock()
		e.conns++
		s.mu.Unlock()
		cs.exp = e
	}
	return nil
}

// errAborted marks a clean OPT_ABORT client disconnect.
var errAborted = errors.New("nbd: client aborted")

// reqHdr is a decoded transmission request.
type reqHdr struct {
	flags  uint16
	typ    uint16
	handle uint64
	offset uint64
	length uint32
}

// transmission is the request/reply loop.
func (s *Server) transmission(cs *connState) error {
	for {
		hdr := cs.reqHdrBuf[:]
		if err := cs.readn(hdr); err != nil {
			return err
		}
		if binary.BigEndian.Uint32(hdr[:4]) != requestMagic {
			return fmt.Errorf("bad request magic 0x%x", binary.BigEndian.Uint32(hdr[:4]))
		}
		req := reqHdr{
			flags:  binary.BigEndian.Uint16(hdr[4:6]),
			typ:    binary.BigEndian.Uint16(hdr[6:8]),
			handle: binary.BigEndian.Uint64(hdr[8:16]),
			offset: binary.BigEndian.Uint64(hdr[16:24]),
			length: binary.BigEndian.Uint32(hdr[24:28]),
		}
		s.mu.RLock()
		shutdown := s.closing
		s.mu.RUnlock()
		if shutdown {
			// Drain DISC politely; everything else gets ESHUTDOWN.
			if req.typ == CmdDisc {
				return nil
			}
			if err := s.replyErr(cs, req.handle, ErrESHUTDOWN, "request failed"); err != nil {
				return err
			}
			continue
		}
		switch req.typ {
		case CmdDisc:
			s.logf("nbd: %s disconnect", cs.conn.RemoteAddr())
			return nil
		case CmdRead:
			if err := s.handleRead(cs, req); err != nil {
				return err
			}
		case CmdWrite:
			if err := s.handleWrite(cs, req); err != nil {
				return err
			}
		case CmdFlush:
			// Flush takes no payload; length/offset are ignored.
			if err := cs.backend.Flush(); err != nil {
				if err2 := s.replyErr(cs, req.handle, errnoToNBD(err), err.Error()); err2 != nil {
					return err2
				}
				continue
			}
			if err := s.replyOK(cs, req.handle); err != nil {
				return err
			}
		case CmdTrim:
			if cs.readOnly {
				if err := s.replyErr(cs, req.handle, ErrEPERM, "request failed"); err != nil {
					return err
				}
				continue
			}
			if !s.opts.EnableTrim {
				if err := s.replyErr(cs, req.handle, ErrEOPNOTSUPP, "request failed"); err != nil {
					return err
				}
				continue
			}
			if err := cs.checkRange(req.offset, req.length); err != nil {
				if err2 := s.replyErr(cs, req.handle, ErrEINVAL, "request failed"); err2 != nil {
					return err2
				}
				continue
			}
			if err := cs.backend.Trim(int64(req.offset), req.length); err != nil {
				if err2 := s.replyErr(cs, req.handle, errnoToNBD(err), err.Error()); err2 != nil {
					return err2
				}
				continue
			}
			if err := s.replyOK(cs, req.handle); err != nil {
				return err
			}
		case CmdWriteZeroes:
			if cs.readOnly {
				if err := s.replyErr(cs, req.handle, ErrEPERM, "request failed"); err != nil {
					return err
				}
				continue
			}
			if !s.opts.EnableWriteZeroes {
				if err := s.replyErr(cs, req.handle, ErrEOPNOTSUPP, "request failed"); err != nil {
					return err
				}
				continue
			}
			if err := cs.checkRange(req.offset, req.length); err != nil {
				if err2 := s.replyErr(cs, req.handle, ErrEINVAL, "request failed"); err2 != nil {
					return err2
				}
				continue
			}
			punch := req.flags&cmdFlagNoHole == 0
			if err := cs.backend.WriteZeroes(int64(req.offset), req.length, punch); err != nil {
				if err2 := s.replyErr(cs, req.handle, errnoToNBD(err), err.Error()); err2 != nil {
					return err2
				}
				continue
			}
			if err := s.replyOK(cs, req.handle); err != nil {
				return err
			}
		case CmdBlockStatus:
			payload, code, msg := s.computeBlockStatus(cs, req)
			if code != ErrOK {
				// BLOCK_STATUS replies are always structured (spec).
				if err := s.replyStructuredError(cs, req.handle, code, msg); err != nil {
					return err
				}
				continue
			}
			if err := cs.writeBlockStatusReply(req.handle, payload, ErrOK, ""); err != nil {
				return err
			}
		case CmdCache:
			// Cache hint: we read straight through the page cache, so
			// the hint is a no-op. Acknowledge it (SEND_CACHE is
			// advertised) so clients do not treat it as an error.
			if req.length != 0 {
				if err := drain(cs.br, int64(req.length)); err != nil {
					return err
				}
			}
			if err := s.replyOK(cs, req.handle); err != nil {
				return err
			}
		default:
			s.logf("nbd: %s unsupported command %d", cs.conn.RemoteAddr(), req.typ)
			if err := s.replyErr(cs, req.handle, ErrEOPNOTSUPP, "request failed"); err != nil {
				return err
			}
		}
	}
}

// transmissionPipelined is the transmission loop used when structured
// replies are negotiated. Decoding stays sequential (the wire is a byte
// stream and WRITE payloads must be consumed in order), but backend work
// is dispatched to worker goroutines: structured replies are matched by
// handle, so replying out of order is legal. A per-connection semaphore
// bounds concurrency and provides backpressure to the decode loop.
func (s *Server) transmissionPipelined(cs *connState) error {
	for {
		hdr := cs.reqHdrBuf[:]
		if err := cs.readn(hdr); err != nil {
			return err
		}
		if m := binary.BigEndian.Uint32(hdr[:4]); m != requestMagic {
			return fmt.Errorf("bad request magic 0x%x", m)
		}
		cs.replyMu.Lock()
		werr := cs.wErr
		cs.replyMu.Unlock()
		if werr != nil {
			return werr
		}
		req := reqHdr{
			flags:  binary.BigEndian.Uint16(hdr[4:6]),
			typ:    binary.BigEndian.Uint16(hdr[6:8]),
			handle: binary.BigEndian.Uint64(hdr[8:16]),
			offset: binary.BigEndian.Uint64(hdr[16:24]),
			length: binary.BigEndian.Uint32(hdr[24:28]),
		}
		s.mu.RLock()
		shutdown := s.closing
		s.mu.RUnlock()
		if shutdown {
			if req.typ == CmdDisc {
				return nil
			}
			// Drain WRITE payloads to keep framing before replying.
			if req.typ == CmdWrite && req.length > 0 {
				if _, err := io.CopyN(io.Discard, cs.br, int64(req.length)); err != nil {
					return err
				}
			}
			if err := s.replyPipelinedErr(cs, req.handle, ErrESHUTDOWN, "request failed"); err != nil {
				return err
			}
			continue
		}
		switch req.typ {
		case CmdDisc:
			s.logf("nbd: %s disconnect", cs.conn.RemoteAddr())
			return nil
		case CmdRead:
			if req.length == 0 {
				if err := s.replyPipelinedDone(cs, req.handle); err != nil {
					return err
				}
				continue
			}
			if req.length > MaxPayload {
				if err := s.replyPipelinedErr(cs, req.handle, ErrEINVAL, fmt.Sprintf("read length %d exceeds max payload %d", req.length, MaxPayload)); err != nil {
					return err
				}
				continue
			}
			if err := cs.checkRange(req.offset, req.length); err != nil {
				if err2 := s.replyPipelinedErr(cs, req.handle, ErrEINVAL, "read failed"); err2 != nil {
					return err2
				}
				continue
			}
			s.dispatch(cs, func(cs *connState) error { return s.readWorker(cs, req) })
		case CmdWrite:
			// Payload must be consumed from the wire here; the backend
			// write itself runs on a worker.
			if req.length > MaxPayload {
				if _, err := io.CopyN(io.Discard, cs.br, int64(req.length)); err != nil {
					return err
				}
				if err2 := s.replyPipelinedErr(cs, req.handle, ErrEINVAL, "request failed"); err2 != nil {
					return err2
				}
				continue
			}
			buf := cs.getReqBuf(int(req.length))
			if err := cs.readn(buf); err != nil {
				cs.putReqBuf(buf)
				return err
			}
			if cs.readOnly {
				s.dispatch(cs, func(cs *connState) error {
					return cs.writeStructuredReply(req.handle, ErrEPERM, "request failed", 0, nil)
				})
				continue
			}
			if err := cs.checkRange(req.offset, req.length); err != nil {
				s.dispatch(cs, func(cs *connState) error {
					return cs.writeStructuredReply(req.handle, ErrEINVAL, "request failed", 0, nil)
				})
				continue
			}
			s.dispatch(cs, func(cs *connState) error { return s.writeWorker(cs, req, buf) })
		case CmdFlush:
			// FLUSH must cover all previously received WRITEs, so drain
			// every in-flight worker before flushing.
			if err := s.drainWorkers(cs); err != nil {
				return err
			}
			err := cs.backend.Flush()
			code := uint32(ErrOK)
			msg := ""
			if err != nil {
				code, msg = errnoToNBD(err), err.Error()
			}
			if err2 := s.replyPipelinedReply(cs, req.handle, code, msg); err2 != nil {
				return err2
			}
		case CmdTrim:
			if cs.readOnly {
				if err := s.replyPipelinedErr(cs, req.handle, ErrEPERM, "request failed"); err != nil {
					return err
				}
				continue
			}
			if !s.opts.EnableTrim {
				if err := s.replyPipelinedErr(cs, req.handle, ErrEOPNOTSUPP, "request failed"); err != nil {
					return err
				}
				continue
			}
			if err := cs.checkRange(req.offset, req.length); err != nil {
				if err2 := s.replyPipelinedErr(cs, req.handle, ErrEINVAL, "request failed"); err2 != nil {
					return err2
				}
				continue
			}
			s.dispatch(cs, func(cs *connState) error {
				err := cs.backend.Trim(int64(req.offset), req.length)
				code := uint32(ErrOK)
				msg := ""
				if err != nil {
					code, msg = errnoToNBD(err), err.Error()
				}
				return cs.writeStructuredReply(req.handle, code, msg, 0, nil)
			})
		case CmdWriteZeroes:
			if cs.readOnly {
				if err := s.replyPipelinedErr(cs, req.handle, ErrEPERM, "request failed"); err != nil {
					return err
				}
				continue
			}
			if !s.opts.EnableWriteZeroes {
				if err := s.replyPipelinedErr(cs, req.handle, ErrEOPNOTSUPP, "request failed"); err != nil {
					return err
				}
				continue
			}
			if err := cs.checkRange(req.offset, req.length); err != nil {
				if err2 := s.replyPipelinedErr(cs, req.handle, ErrEINVAL, "request failed"); err2 != nil {
					return err2
				}
				continue
			}
			punch := req.flags&cmdFlagNoHole == 0
			s.dispatch(cs, func(cs *connState) error {
				err := cs.backend.WriteZeroes(int64(req.offset), req.length, punch)
				code := uint32(ErrOK)
				msg := ""
				if err != nil {
					code, msg = errnoToNBD(err), err.Error()
				}
				return cs.writeStructuredReply(req.handle, code, msg, 0, nil)
			})
		case CmdBlockStatus:
			// The status walk can touch many replicas: run it on a
			// worker so the decode loop keeps reading.
			s.dispatch(cs, func(cs *connState) error {
				payload, code, msg := s.computeBlockStatus(cs, req)
				return cs.writeBlockStatusReply(req.handle, payload, code, msg)
			})
		case CmdCache:
			if req.length != 0 {
				if err := drain(cs.br, int64(req.length)); err != nil {
					return err
				}
			}
			if err := s.replyPipelinedReply(cs, req.handle, ErrOK, ""); err != nil {
				return err
			}
		default:
			s.logf("nbd: %s unsupported command %d", cs.conn.RemoteAddr(), req.typ)
			if err := s.replyPipelinedErr(cs, req.handle, ErrEOPNOTSUPP, "request failed"); err != nil {
				return err
			}
		}
	}
}

// dispatch runs fn on a worker goroutine, blocking until a slot frees so
// at most cs.workers backend operations are in flight per connection.
func (s *Server) dispatch(cs *connState, fn func(cs *connState) error) {
	cs.sem <- struct{}{}
	cs.replyMu.Lock()
	cs.outstand++
	cs.replyMu.Unlock()
	cs.wg2.Add(1)
	go func() {
		defer cs.wg2.Done()
		defer func() { <-cs.sem }()
		if err := fn(cs); err != nil {
			cs.replyMu.Lock()
			if cs.wErr == nil {
				cs.wErr = err
			}
			cs.replyMu.Unlock()
		}
	}()
}

// drainWorkers acquires every worker slot, runs the queued work to
// completion, then releases. Used by FLUSH, which must cover all prior
// writes on the connection.
func (s *Server) drainWorkers(cs *connState) error {
	for i := 0; i < cs.workers; i++ {
		select {
		case cs.sem <- struct{}{}:
		case <-time.After(30 * time.Second):
			return fmt.Errorf("timed out draining workers")
		}
	}
	// Drain the reply queue too: FLUSH's reply must not overtake queued
	// write replies, so flush any buffered bytes to the wire.
	cs.replyMu.Lock()
	err := cs.bw.Flush()
	if err != nil && cs.wErr == nil {
		cs.wErr = err
	}
	cs.replyMu.Unlock()
	for i := 0; i < cs.workers; i++ {
		<-cs.sem
	}
	return err
}

// readWorker performs a backend READ and writes the structured reply.
func (s *Server) readWorker(cs *connState, req reqHdr) error {
	buf := cs.getReqBuf(int(req.length))
	defer cs.putReqBuf(buf)
	n, err := cs.backend.ReadAt(buf, int64(req.offset))
	if err != nil && (n != int(req.length) || err != io.EOF) {
		return cs.writeStructuredReply(req.handle, errnoToNBD(err), "read failed", 0, nil)
	}
	return cs.writeStructuredReply(req.handle, ErrOK, "", req.offset, buf[:n])
}

// writeWorker performs a backend WRITE (payload already read) and replies.
func (s *Server) writeWorker(cs *connState, req reqHdr, buf []byte) error {
	defer cs.putReqBuf(buf)
	var code uint32
	var msg string
	n, err := cs.backend.WriteAt(buf, int64(req.offset))
	if err != nil || n != len(buf) {
		if err == nil {
			err = io.ErrShortWrite
		}
		code, msg = errnoToNBD(err), "request failed"
	} else if req.flags&cmdFlagFUA != 0 {
		if ferr := cs.backend.Flush(); ferr != nil {
			code, msg = errnoToNBD(ferr), ferr.Error()
		}
	}
	return cs.writeStructuredReply(req.handle, code, msg, 0, nil)
}

// replyPipelined* write replies from the decode loop; they take replyMu
// because worker goroutines may write replies concurrently.

func (s *Server) replyPipelinedErr(cs *connState, handle uint64, code uint32, msg string) error {
	return s.replyPipelinedReply(cs, handle, code, msg)
}

func (s *Server) replyPipelinedDone(cs *connState, handle uint64) error {
	return s.replyPipelinedReply(cs, handle, ErrOK, "")
}

func (s *Server) replyPipelinedReply(cs *connState, handle uint64, code uint32, msg string) error {
	cs.replyMu.Lock()
	defer cs.replyMu.Unlock()
	if cs.wErr != nil {
		return cs.wErr
	}
	var err error
	switch {
	case !cs.structured:
		if err = writeSimpleReply(cs.bw, handle, code); err == nil {
			err = cs.bw.Flush()
		}
	case code == ErrOK:
		err = s.replyStructuredDone(cs, handle)
	default:
		err = s.replyStructuredError(cs, handle, code, msg)
	}
	if err != nil && cs.wErr == nil {
		cs.wErr = err
	}
	return err
}

// writeStructuredReply serialises a worker's reply onto bw. It flushes
// when no dispatched replies remain outstanding, batching writes under
// load while guaranteeing an idle connection has everything on the wire.
func (cs *connState) writeStructuredReply(handle uint64, code uint32, msg string, offset uint64, data []byte) error {
	cs.replyMu.Lock()
	defer cs.replyMu.Unlock()
	if cs.wErr != nil {
		return cs.wErr
	}
	var err error
	switch {
	case !cs.structured:
		// Simple reply (the pipelined loop also serves clients that did
		// not negotiate structured replies, e.g. the kernel nbd driver):
		// header, then the READ payload on success. On error no payload
		// follows (NBD spec: the server MUST NOT send any for a failed
		// request it does not disconnect on).
		err = writeSimpleReply(cs.bw, handle, code)
		if err == nil && code == ErrOK && len(data) > 0 {
			_, err = cs.bw.Write(data)
		}
		// A simple-reply client (the kernel nbd driver over netlink) sends
		// a request and blocks on its reply, so the reply must reach the
		// wire now — flush, unlike the structured path which batches.
		if err == nil {
			err = cs.bw.Flush()
		}
	case code != ErrOK:
		err = writeStructuredErrorChunk(cs.bw, handle, code, msg)
	case len(data) > 0:
		var hdr [20]byte
		binary.BigEndian.PutUint32(hdr[:4], structuredReplyMagic)
		binary.BigEndian.PutUint16(hdr[4:6], 0)
		binary.BigEndian.PutUint16(hdr[6:8], chunkTypeOffsetData)
		binary.BigEndian.PutUint64(hdr[8:16], handle)
		binary.BigEndian.PutUint32(hdr[16:20], uint32(len(data))+8)
		if _, err = cs.bw.Write(hdr[:]); err == nil {
			var off [8]byte
			binary.BigEndian.PutUint64(off[:], offset)
			_, err = cs.bw.Write(off[:])
		}
		if err == nil {
			_, err = cs.bw.Write(data)
		}
		if err == nil {
			err = writeStructuredDoneChunk(cs.bw, handle)
		}
	default:
		err = writeStructuredDoneChunk(cs.bw, handle)
	}
	cs.outstand--
	if cs.outstand <= 0 {
		cs.outstand = 0
		if ferr := cs.bw.Flush(); ferr != nil && err == nil {
			err = ferr
		}
	}
	if err != nil && cs.wErr == nil {
		cs.wErr = err
	}
	return err
}

// writeSimpleReply writes a simple reply header (magic, error, handle)
// without flushing, on a stack buffer.
func writeSimpleReply(w io.Writer, handle uint64, code uint32) error {
	var b [16]byte
	binary.BigEndian.PutUint32(b[:4], simpleReplyMagic)
	binary.BigEndian.PutUint32(b[4:8], code)
	binary.BigEndian.PutUint64(b[8:16], handle)
	_, err := w.Write(b[:])
	return err
}

// writeStructuredDoneChunk / writeStructuredErrorChunk write reply chunks
// without flushing; they use stack headers so they cost no allocations.
func writeStructuredDoneChunk(w io.Writer, handle uint64) error {
	var b [20]byte
	binary.BigEndian.PutUint32(b[:4], structuredReplyMagic)
	binary.BigEndian.PutUint16(b[4:6], chunkFlagDone)
	binary.BigEndian.PutUint16(b[6:8], chunkTypeNone)
	binary.BigEndian.PutUint64(b[8:16], handle)
	_, err := w.Write(b[:])
	return err
}

func writeStructuredErrorChunk(w io.Writer, handle uint64, code uint32, msg string) error {
	p := make([]byte, 4+len(msg))
	binary.BigEndian.PutUint32(p[:4], code)
	copy(p[4:], msg)
	var hdr [20]byte
	binary.BigEndian.PutUint32(hdr[:4], structuredReplyMagic)
	binary.BigEndian.PutUint16(hdr[4:6], chunkFlagDone)
	binary.BigEndian.PutUint16(hdr[6:8], chunkTypeError)
	binary.BigEndian.PutUint64(hdr[8:16], handle)
	binary.BigEndian.PutUint32(hdr[16:20], uint32(len(p)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(p)
	return err
}

// checkRange validates a request against the export size, refreshing
// the cached size from the backend when the request falls outside it:
// an export grown online (resize while a client is connected) is
// accepted on the very next request, no reconnect needed. Requests
// past a shrunk size fail like any out-of-range request; shrinking
// under a live guest is not a safe operation in NBD at all.
func (cs *connState) checkRange(offset uint64, length uint32) error {
	if err := validRange(cs.size.Load(), offset, length); err == nil {
		return nil
	}
	size := cs.backend.Size()
	cs.size.Store(size)
	return validRange(size, offset, length)
}

// validRange checks offset+length lies inside the export.
func validRange(size, offset uint64, length uint32) error {
	if offset >= size {
		return fmt.Errorf("offset past EOF")
	}
	if uint64(length) > size-offset {
		return fmt.Errorf("length past EOF")
	}
	return nil
}

// handleRead performs a READ and replies (structured chunks when negotiated).
func (s *Server) handleRead(cs *connState, req reqHdr) error {
	if req.length == 0 {
		// Zero-length read: legal, replies empty.
		return s.replyReadDone(cs, req.handle)
	}
	if req.length > MaxPayload || req.flags&cmdFlagDF != 0 && req.length > MaxPayload {
		if cs.structured {
			return s.replyStructuredError(cs, req.handle, ErrEINVAL, fmt.Sprintf("read length %d exceeds max payload %d", req.length, MaxPayload))
		}
		return s.replyErr(cs, req.handle, ErrEINVAL, "request failed")
	}
	if err := cs.checkRange(req.offset, req.length); err != nil {
		return s.replyReadError(cs, req.handle, ErrEINVAL)
	}
	buf := cs.getBuf(int(req.length))
	defer cs.putBuf(buf)
	n, err := cs.backend.ReadAt(buf, int64(req.offset))
	if err != nil && (n != int(req.length) || err != io.EOF) {
		return s.replyReadError(cs, req.handle, errnoToNBD(err))
	}
	buf = buf[:n]
	if !cs.structured {
		return s.replySimple(cs, req.handle, ErrOK, buf)
	}
	// Structured: OFFSET_DATA chunks (<= MaxPayload each; length <= MaxPayload so one chunk) + DONE.
	if n > 0 {
		hdr := cs.scratch[:20]
		binary.BigEndian.PutUint32(hdr[:4], structuredReplyMagic)
		binary.BigEndian.PutUint16(hdr[4:6], 0) // no flags on data chunk
		binary.BigEndian.PutUint16(hdr[6:8], chunkTypeOffsetData)
		binary.BigEndian.PutUint64(hdr[8:16], req.handle)
		binary.BigEndian.PutUint32(hdr[16:20], uint32(n)+8)
		if _, err := cs.bw.Write(hdr); err != nil {
			return err
		}
		off := cs.scratch[:8]
		binary.BigEndian.PutUint64(off, req.offset)
		if _, err := cs.bw.Write(off); err != nil {
			return err
		}
		if _, err := cs.bw.Write(buf); err != nil {
			return err
		}
	}
	return s.replyStructuredDone(cs, req.handle)
}

// replyOK replies success for a non-read transmission command in whichever
// reply format (simple vs structured) the client negotiated. Sending a simple
// reply after STRUCTURED_REPLY was acknowledged breaks QEMU's block layer
// (it treats the unexpected magic as a protocol error and fails all I/O).
func (s *Server) replyOK(cs *connState, handle uint64) error {
	if cs.structured {
		return s.replyStructuredDone(cs, handle)
	}
	return s.replySimple(cs, handle, ErrOK, nil)
}

// replyErr replies a transmission failure in the negotiated reply format.
func (s *Server) replyErr(cs *connState, handle uint64, code uint32, msg string) error {
	s.logf("nbd: %s request error handle=%d code=%d: %s", cs.conn.RemoteAddr(), handle, code, msg)
	if cs.structured {
		return s.replyStructuredError(cs, handle, code, msg)
	}
	return s.replySimple(cs, handle, code, nil)
}

// replyReadError replies a read failure in structured or simple form.
func (s *Server) replyReadError(cs *connState, handle uint64, code uint32) error {
	return s.replyErr(cs, handle, code, "read failed")
}

// replyReadDone replies an empty successful read.
func (s *Server) replyReadDone(cs *connState, handle uint64) error {
	if cs.structured {
		return s.replyStructuredDone(cs, handle)
	}
	return s.replySimple(cs, handle, ErrOK, nil)
}

// handleWrite reads payload from the wire then writes it.
func (s *Server) handleWrite(cs *connState, req reqHdr) error {
	if req.length > MaxPayload {
		return s.replyErr(cs, req.handle, ErrEINVAL, "request failed")
	}
	if cs.readOnly {
		// Must drain payload before replying to keep framing.
		if _, err := io.CopyN(io.Discard, cs.br, int64(req.length)); err != nil {
			return err
		}
		return s.replyErr(cs, req.handle, ErrEPERM, "request failed")
	}
	if err := cs.checkRange(req.offset, req.length); err != nil {
		if _, err := io.CopyN(io.Discard, cs.br, int64(req.length)); err != nil {
			return err
		}
		return s.replyErr(cs, req.handle, ErrEINVAL, "request failed")
	}
	buf := cs.getBuf(int(req.length))
	defer cs.putBuf(buf)
	if err := cs.readn(buf); err != nil {
		return err
	}
	// FUA: spec allows replying ok after write; we flush to honour it.
	var werr error
	n, werr := cs.backend.WriteAt(buf, int64(req.offset))
	if werr != nil || n != int(req.length) {
		if werr == nil {
			werr = io.ErrShortWrite
		}
		return s.replyErr(cs, req.handle, errnoToNBD(werr), "request failed")
	}
	if req.flags&cmdFlagFUA != 0 {
		if err := cs.backend.Flush(); err != nil {
			return s.replyErr(cs, req.handle, errnoToNBD(err), err.Error())
		}
	}
	return s.replyOK(cs, req.handle)
}

// replySimple writes a simple reply: magic + err + handle (+ optional data).
func (s *Server) replySimple(cs *connState, handle uint64, errCode uint32, data []byte) error {
	hdr := cs.scratch[:16]
	binary.BigEndian.PutUint32(hdr[:4], simpleReplyMagic)
	binary.BigEndian.PutUint32(hdr[4:8], errCode)
	binary.BigEndian.PutUint64(hdr[8:16], handle)
	if _, err := cs.bw.Write(hdr); err != nil {
		return err
	}
	if len(data) > 0 {
		if _, err := cs.bw.Write(data); err != nil {
			return err
		}
	}
	return cs.bw.Flush()
}

// replyStructuredDone writes a NONE chunk with DONE flag.
func (s *Server) replyStructuredDone(cs *connState, handle uint64) error {
	b := cs.scratch[:20]
	binary.BigEndian.PutUint32(b[:4], structuredReplyMagic)
	binary.BigEndian.PutUint16(b[4:6], chunkFlagDone)
	binary.BigEndian.PutUint16(b[6:8], chunkTypeNone)
	binary.BigEndian.PutUint64(b[8:16], handle)
	binary.BigEndian.PutUint32(b[16:20], 0)
	if _, err := cs.bw.Write(b); err != nil {
		return err
	}
	return cs.bw.Flush()
}

// replyStructuredError writes an ERROR chunk (with DONE) carrying the code.
func (s *Server) replyStructuredError(cs *connState, handle uint64, code uint32, msg string) error {
	// chunk payload: u32 error + message bytes
	p := make([]byte, 4+len(msg))
	binary.BigEndian.PutUint32(p[:4], code)
	copy(p[4:], msg)
	var hdr [20]byte
	binary.BigEndian.PutUint32(hdr[:4], structuredReplyMagic)
	binary.BigEndian.PutUint16(hdr[4:6], chunkFlagDone)
	binary.BigEndian.PutUint16(hdr[6:8], chunkTypeError)
	binary.BigEndian.PutUint64(hdr[8:16], handle)
	binary.BigEndian.PutUint32(hdr[16:20], uint32(len(p)))
	if _, err := cs.bw.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := cs.bw.Write(p); err != nil {
		return err
	}
	return cs.bw.Flush()
}

// errnoToNBD maps a Go/os error to an NBD wire error code.
func errnoToNBD(err error) uint32 {
	var errno syscall.Errno
	if errors.As(err, &errno) {
		// On Linux the wire code is simply uint32(-errno). On darwin our
		// syscall numbers differ from Linux errno values; the MVP dev host
		// is darwin, so map common codes explicitly.
		return errnoToNBDLinux(errno)
	}
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return ErrEIO
	case errors.Is(err, os.ErrPermission):
		return ErrEPERM
	case errors.Is(err, os.ErrNotExist):
		return ErrENOENT
	default:
		return ErrEIO
	}
}

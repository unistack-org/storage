package sdsnet

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/unistack-org/storage/pkg/qos"
)

// handshakeTLS bounds the TLS handshake on an accepted connection so a
// stuck peer cannot hold the accept goroutine's resources open.
const handshakeTLS = 10 * time.Second

// Backend is the storage a Server exposes over the wire. store.Backend
// satisfies it; tests use an in-memory implementation.
type Backend interface {
	// Size returns the volume size in bytes.
	Size() uint64
	// ReadAt reads len(p) bytes at off; io.EOF at/after end maps to
	// StatusEOF.
	ReadAt(ctx context.Context, oid uint64, off uint64, p []byte) (int, error)
	// WriteAt writes p at off.
	WriteAt(ctx context.Context, oid uint64, off uint64, p []byte) error
	// WriteZeroes zeroes [off, off+n); sparse requests a punched hole.
	WriteZeroes(ctx context.Context, oid uint64, off uint64, n uint64, sparse bool) error
	// Sync persists prior writes.
	Sync(ctx context.Context) error
	// Remove deletes the object; a missing object is not an error
	// (vacuum vacuums idempotently).
	Remove(ctx context.Context, oid uint64) error
	// Stat returns the object's size, or os.ErrNotExist when the
	// object is absent (recovery uses it to find thin/missing
	// replicas; unlike store.Lookup it never creates).
	Stat(ctx context.Context, oid uint64) (uint64, error)
}

// statInfoer is the optional Backend extension for allocated-byte
// accounting (OpStatInfo, live vacuum). It returns the apparent size
// and the bytes actually allocated on disk (st_blocks*512): a
// punched/fully-sparse object has size>0 and alloc==0. Backends that
// omit it get StatusNotSupp on OpStatInfo (per-op mixed-version
// degradation), which is exactly how an old server behaves.
type statInfoer interface {
	StatInfo(ctx context.Context, oid uint64) (uint64, uint64, error)
}

// statFSer is the optional Backend extension that exposes the filesystem
// behind the store (OpStatFS, cluster capacity metrics): bytes used by
// the store's data, plus the filesystem's free and total bytes. Backends
// without a filesystem answer StatusNotSupp (per-op mixed-version
// degradation, exactly like an old server).
type statFSer interface {
	StatFS(ctx context.Context) (usage, free, total uint64, err error)
}

// Server serves Backends over accepted connections. Every connection is
// bound to a single export name by the handshake. Exactly one of
// Backend (single anonymous export: any requested name maps to it) or
// Exports (name-routed) should be set.
type Server struct {
	// Backend serves every export name when Exports is nil.
	Backend Backend
	// Exports routes handshake names to backends; an unknown name is
	// rejected with StatusUnknown.
	Exports map[string]Backend
	// ReadOnly rejects all mutating operations (status read-only).
	ReadOnly bool
	// Limits, when set, is consulted per handshake: it returns the QoS
	// limiter pair for an export name (nil = unlimited). The server
	// throttles every op of the connection through it. An OSD uses it
	// to enforce per-volume classes (per-export = per-volume in the
	// cluster data path, where exports are named by volume).
	Limits func(export string) *qos.Pair
	// Aggregate, when set, throttles the whole disk: every op of every
	// connection passes it before the per-export pair. This is the
	// "limit iops on the physical device" knob — the per-OSD ceiling
	// that keeps one noisy volume from starving its neighbours.
	Aggregate *qos.Pair
	// TLS, when set, wraps every accepted connection in TLS (mutual:
	// use tlsconf.Config.ServerConfig, which requires and verifies a
	// client certificate). The handshake must complete within
	// handshakeTLS; plain clients are then rejected, TLS clients are
	// rejected by plain servers — a mixed fleet must migrate at once.
	TLS *tls.Config
	// Metrics, when set, receives one sample per served request and
	// per connection close (see ServerMetrics). Called on the request's
	// serving goroutine right before the reply is flushed: keep the
	// callbacks cheap (counter/histogram updates) and never blocking.
	// It is the exporter seam: pkg/sdsnet stays dependency-free, and
	// the binary maps the events onto its metrics library.
	Metrics *ServerMetrics
	// Logf receives connection lifecycle and request errors (may be nil).
	Logf func(format string, args ...any)

	minEpoch atomic.Uint32
	// draining is set by Shutdown (and Close): connection loops finish
	// the request in flight, answer further requests with StatusIO
	// (clients retry elsewhere), and exit. Direct calls answer StatusIO
	// too, and Shutdown/Close wait for the in-flight ones to finish.
	draining atomic.Bool

	// directInflight counts in-flight in-process (Direct.Do) calls.
	// Shutdown/Close wait for it to reach zero so a direct call never
	// runs on a store the caller is about to close. The hot path
	// (directEnter/directLeave) is lock-free: a plain atomic counter, no
	// mutex or sync.Cond. The stop path (directWaitAll) polls it, which
	// is fine because it only runs during shutdown.
	directInflight atomic.Int64

	// mu guards the stop protocol. The rule that keeps the two
	// WaitGroups below race-free: every Add happens while holding mu and
	// only while closedF is still false, and Close/Shutdown set closedF
	// under mu before waiting. So no Add can ever overlap (or follow) the
	// Wait they do — that overlap is what the race detector reported as
	// a write in Close against a read in ServeListeners (sync.WaitGroup
	// models Add-from-zero as a read of wg.sema and the first Wait as a
	// write to it), and it is also what panicked as "WaitGroup is reused
	// before previous Wait has returned".
	mu sync.Mutex
	// listeners is the most recently served batch; it backs Addr().
	listeners []net.Listener
	// serves holds every listener whose accept loop is still running,
	// however many ServeListeners calls it came from (pkg/osd serves a
	// SO_REUSEPORT probe batch and the control listener on one Server).
	// Close/Shutdown close these, and an accept loop removes its own
	// listener when it finishes, so a listener is never closed twice.
	serves  []net.Listener
	closed  chan struct{}
	closedF bool
	conns   map[net.Conn]*connLife
	// accepts counts the running accept loops; Close/Shutdown wait for it
	// so that no goroutine of the server can touch server state after
	// they return.
	accepts sync.WaitGroup
	// wg counts served connections.
	wg sync.WaitGroup
}

// connLife tracks whether a served connection is executing a request
// (busy) or parked in a read waiting for one. Shutdown closes parked
// connections immediately and lets busy ones finish.
type connLife struct {
	busy atomic.Bool
}

// ServerMetrics is the optional observation seam of a Server: one
// callback per served request (after the reply status is known, before
// the payload/reply is flushed) and one per connection close. The
// server itself keeps no counters — a binary that exposes Prometheus/
// VictoriaMetrics metrics plugs in here without pkg/sdsnet gaining a
// dependency. All callbacks run on the serving goroutines; a nil
// callback is skipped.
type ServerMetrics struct {
	// Request records one completed request: the op, its status, the
	// payload bytes moved in the request direction (write payload) and
	// out of the server (read reply), and the time from header decode
	// to dispatch completion (throttle/queue time included).
	Request func(op Op, status Status, bytesIn, bytesOut uint64, dur time.Duration)
	// ConnAccepted reports a connection that completed the handshake
	// (paired with ConnClosed when the connection ends).
	ConnAccepted func()
	// ConnClosed reports a connection that ended, with the number of
	// requests it served.
	ConnClosed func(ops uint64)
}

// SetMinEpoch enables placement-epoch fencing: requests carrying an
// epoch below min are rejected with StatusStale (response value = min),
// so clients learn to refresh their cluster map. min == 0 disables
// fencing (requests are accepted at any epoch).
func (s *Server) SetMinEpoch(min uint32) { s.minEpoch.Store(min) }

// MinEpoch returns the current fencing floor.
func (s *Server) MinEpoch() uint32 { return s.minEpoch.Load() }

// lookup resolves an export name to its backend.
func (s *Server) lookup(name string) (Backend, bool) {
	if s.Exports != nil {
		b, ok := s.Exports[name]
		return b, ok
	}
	return s.Backend, s.Backend != nil
}

// Serve listens on addr ("host:port") and serves until Close. It returns
// nil after Close stops the accept loop.
func (s *Server) Serve(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.ServeListener(ln)
}

// ServeListener serves on an already-bound listener. Callers that must
// know the resolved address (port 0) before serving — to advertise it in
// cluster metadata, say — bind it themselves and use this, so the
// advertised address is the one actually served.
func (s *Server) ServeListener(ln net.Listener) error {
	return s.ServeListeners([]net.Listener{ln})
}

// ServeListeners accepts on every listener in turn, one goroutine each:
// with SO_REUSEPORT sockets (see ListenReusePort) the kernel spreads
// connections over them, which removes the single accept-queue lock and
// lets each pinned worker group accept on its own NUMA node. It returns
// when the server is closed and all accept loops are done; the first
// non-closure accept error is returned.
func (s *Server) ServeListeners(lns []net.Listener) error {
	s.mu.Lock()
	s.listeners = lns
	if s.closed == nil {
		s.closed = make(chan struct{})
	}
	closed := s.closed
	stopping := s.closedF
	s.mu.Unlock()
	var errOnce sync.Once
	var firstErr error
	for _, ln := range lns {
		if stopping {
			// The server is already closed: never start a loop that no
			// Close/Shutdown would wait for.
			_ = ln.Close()
			continue
		}
		s.mu.Lock()
		if s.closedF {
			s.mu.Unlock()
			_ = ln.Close()
			continue
		}
		s.serves = append(s.serves, ln)
		s.accepts.Add(1)
		s.mu.Unlock()
		go func(ln net.Listener) {
			defer s.accepts.Done()
			if err := s.acceptLoop(ln, closed); err != nil {
				errOnce.Do(func() { firstErr = err })
			}
		}(ln)
	}
	s.accepts.Wait()
	return firstErr
}

// unserve removes ln from the set Close/Shutdown closes and returns
// whether it was still there. The first caller to claim it owns the
// responsibility to close it, so a listener is never closed twice (a
// second close would surface as a spurious error from Close).
func (s *Server) unserve(ln net.Listener) bool {
	for i, l := range s.serves {
		if l != ln {
			continue
		}
		s.serves = append(s.serves[:i], s.serves[i+1:]...)
		return true
	}
	return false
}

// acceptLoop is the per-listener accept loop of ServeListeners.
func (s *Server) acceptLoop(ln net.Listener, closed chan struct{}) error {
	var wg sync.WaitGroup
	defer func() {
		s.mu.Lock()
		owned := s.unserve(ln)
		s.mu.Unlock()
		if owned {
			_ = ln.Close()
		}
	}()
	for {
		c, err := ln.Accept()
		if err != nil {
			select {
			case <-closed:
				wg.Wait()
				return nil
			default:
			}
			return err
		}
		select {
		case <-closed:
			// Shutdown began after this connection completed; refuse it
			// instead of serving (or handshaking) it.
			_ = c.Close()
			wg.Wait()
			return nil
		default:
		}
		if s.TLS != nil {
			tc := tls.Server(c, s.TLS)
			_ = tc.SetDeadline(time.Now().Add(handshakeTLS))
			// Track the raw socket while it handshakes: a client that
			// connects and stays silent would otherwise hold the accept
			// loop (and therefore Close) for the whole handshake timeout.
			// It is not busy, so the drain closes it like an idle one.
			s.mu.Lock()
			if s.closedF {
				s.mu.Unlock()
				_ = c.Close()
				wg.Wait()
				return nil
			}
			if s.conns == nil {
				s.conns = make(map[net.Conn]*connLife)
			}
			s.conns[c] = &connLife{}
			s.mu.Unlock()
			err := tc.Handshake()
			s.mu.Lock()
			delete(s.conns, c)
			s.mu.Unlock()
			if err != nil {
				_ = c.Close()
				if s.Logf != nil {
					s.Logf("sdsnet: tls handshake: %v", err)
				}
				continue
			}
			_ = tc.SetDeadline(time.Time{})
			c = tc
		}
		life := &connLife{}
		s.mu.Lock()
		if s.closedF {
			s.mu.Unlock()
			_ = c.Close()
			wg.Wait()
			return nil
		}
		if s.conns == nil {
			s.conns = make(map[net.Conn]*connLife)
		}
		s.conns[c] = life
		s.wg.Add(1)
		s.mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer s.wg.Done()
			s.handle(c, life)
			s.mu.Lock()
			delete(s.conns, c)
			s.mu.Unlock()
		}()
	}
}

// ServeConn serves one already-established connection: the same
// handshake + request loop a served socket gets. It is the in-process
// entry point — pair it with Socketpair so a client and this server
// live in one process (see Pool.Local). The connection is tracked like
// a listener-accepted one: Close closes it.
func (s *Server) ServeConn(c net.Conn) {
	life := &connLife{}
	s.mu.Lock()
	if s.closedF {
		s.mu.Unlock()
		_ = c.Close()
		return
	}
	if s.conns == nil {
		s.conns = make(map[net.Conn]*connLife)
	}
	s.conns[c] = life
	s.wg.Add(1)
	s.mu.Unlock()
	defer s.wg.Done()
	s.handle(c, life)
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
}

// Addr returns the listen address (valid once Serve has started). With
// several listeners (ServeListeners) they all share the address; the
// first one answers.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.listeners) == 0 {
		return ""
	}
	return s.listeners[0].Addr().String()
}

// directEnter registers an in-process call as in-flight. Do calls it before
// its draining check, so Shutdown/Close (which set draining and then wait
// for the count to reach zero) always observe a call that is about to run.
// Lock-free: a single atomic increment, no mutex.
func (s *Server) directEnter() {
	s.directInflight.Add(1)
}

// directLeave unregisters an in-process call. Lock-free: a single atomic
// decrement, no mutex.
func (s *Server) directLeave() {
	s.directInflight.Add(-1)
}

// directWaitAll blocks until every in-flight in-process call has finished.
// Close calls it unconditionally; Shutdown calls it from the goroutine that
// signals done, so its ctx can still force an early return. It polls the
// atomic counter: this only runs during shutdown (a cold path), so the
// polling cost is irrelevant, and it avoids any mutex or channel on the
// hot path.
func (s *Server) directWaitAll() {
	for s.directInflight.Load() > 0 {
		runtime.Gosched()
	}
}

// Close stops accepting and waits for every goroutine of the server:
// the accept loops and the per-connection handlers. When it returns,
// nothing of this Server runs any more, so the caller may free what the
// Backends point at. Call it concurrently with Serve.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed == nil {
		s.closed = make(chan struct{})
	}
	if !s.closedF {
		s.closedF = true
		close(s.closed)
	}
	var err error
	for _, ln := range s.serves {
		if e := ln.Close(); e != nil && err == nil {
			err = e
		}
	}
	// Close live connections: handlers blocked in Read must unblock,
	// otherwise Close waits forever on idle/pooled clients.
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	// Mark draining before waiting so a direct call that starts now is
	// counted (directEnter runs before its draining check) and answered
	// StatusIO; in-flight ones finish before Close returns.
	s.draining.Store(true)
	// Accept loops first: while one is still running it can register a
	// new connection, which would be an Add on s.wg after the Wait below.
	s.accepts.Wait()
	s.wg.Wait()
	s.directWaitAll()
	return err
}

// Shutdown drains the server gracefully: it stops accepting (the
// listener closes, Serve returns nil), closes connections that are
// parked between requests, and lets connections with a request in
// flight finish it and then exit the loop. New requests that arrive
// during the drain are answered with StatusIO, so clients fail over and
// retry against another replica instead of hanging. When ctx expires,
// remaining connections are force-closed (Close semantics), so Shutdown
// always returns within the deadline. Call it concurrently with Serve,
// then Close the backend: queued durable writes have been served by the
// time Shutdown returns.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.closed == nil {
		s.closed = make(chan struct{})
	}
	if !s.closedF {
		s.closedF = true
		close(s.closed)
	}
	var err error
	for _, ln := range s.serves {
		if e := ln.Close(); e != nil && err == nil {
			err = e
		}
	}
	s.mu.Unlock()
	s.draining.Store(true)

	done := make(chan struct{})
	go func() {
		// Accept loops first: one that is still running can register a
		// new connection, which would be an Add on s.wg after the Wait.
		s.accepts.Wait()
		s.wg.Wait()
		// In-process calls are not tracked by s.wg; wait for them too so a
		// direct call started before Shutdown never runs on a store the
		// caller is about to close.
		s.directWaitAll()
		close(done)
	}()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-done:
			return err
		case <-ctx.Done():
			// Deadline: force-close whatever is left, exactly like Close.
			s.mu.Lock()
			for c := range s.conns {
				c.Close()
			}
			s.mu.Unlock()
			// Give the killed handlers a moment to unwind; a backend
			// operation that ignores its context must not turn a
			// bounded shutdown into an unbounded one.
			grace := time.NewTimer(100 * time.Millisecond)
			defer grace.Stop()
			select {
			case <-done:
			case <-grace.C:
			}
			if err == nil {
				err = ctx.Err()
			}
			return err
		case <-tick.C:
			// Close connections parked in a read; busy ones finish.
			s.mu.Lock()
			for c, life := range s.conns {
				if !life.busy.Load() {
					c.Close()
				}
			}
			s.mu.Unlock()
		}
	}
}

func (s *Server) logf(format string, args ...any) {
	if s.Logf != nil {
		s.Logf(format, args...)
	}
}

// handle runs one connection: handshake, then the request loop.
func (s *Server) handle(c net.Conn, life *connLife) {
	defer c.Close()
	setNoDelay(c)

	// Handshake: 16-byte fixed part, then the export name.
	var fixed [16]byte
	if _, err := io.ReadFull(c, fixed[:]); err != nil {
		s.logf("sdsnet: handshake short read: %v", err)
		return
	}
	f, err := DecodeHandshakeFixed(fixed[:])
	if err != nil || !f.HasMagic {
		s.logf("sdsnet: handshake bad magic")
		s.reply(c, &RespHeader{Status: StatusInvalid})
		return
	}
	if f.Version != Version {
		s.reply(c, &RespHeader{Status: StatusNotSupp})
		return
	}
	n := int(f.NameLen)
	name := make([]byte, n)
	if n > 0 {
		if _, err := io.ReadFull(c, name); err != nil {
			s.logf("sdsnet: handshake name read: %v", err)
			return
		}
	}
	s.logf("sdsnet: %s connected export=%q", c.RemoteAddr(), string(name))
	backend, ok := s.lookup(string(name))
	if !ok {
		s.logf("sdsnet: %s unknown export %q", c.RemoteAddr(), string(name))
		s.reply(c, &RespHeader{Status: StatusUnknown})
		return
	}
	// The handshake reply's Value carries capability bits: capBatch
	// advertises OpBatch, capBatchAnyOrder additionally allows
	// completion-order replies (FlagsBatchAnyOrder). Clients that see
	// 0 (old servers) never send batch frames.
	if err := s.reply(c, &RespHeader{Status: StatusOK, Value: capBatch | capBatchAnyOrder}); err != nil {
		return
	}
	// Per-connection request count for the ConnClosed metric hook.
	// Accepted/Closed fire as a pair (only for connections that got a
	// StatusOK handshake reply), so a gauge of accepted-minus-closed
	// tracks live connections.
	var connOps uint64
	if s.Metrics != nil {
		if s.Metrics.ConnAccepted != nil {
			s.Metrics.ConnAccepted()
		}
		if s.Metrics.ConnClosed != nil {
			defer func() { s.Metrics.ConnClosed(connOps) }()
		}
	}

	rd := bufio.NewReaderSize(c, 128<<10)
	wr := bufio.NewWriterSize(c, 128<<10)
	ctx := context.Background()
	// QoS pair for this export (nil = unlimited). Resolved once per
	// connection: the handshake binds it, matching the export lookup.
	var limits *qos.Pair
	if s.Limits != nil {
		limits = s.Limits(string(name))
	}
	// Per-connection reusable buffers: stack arrays passed to
	// io.ReadFull/bufio.Writer escape (bufio.Writer.Write forwards to an
	// io.Writer interface), costing one allocation per request. Reusing
	// these makes the warm request loop allocation-free.
	rw := &connRW{rh: make([]byte, ReqHeaderSize), hdr: make([]byte, RespHeaderSize)}
	for {
		if s.draining.Load() {
			// Graceful drain: finish the connection after the last
			// completed request; pooled clients reconnect to a peer.
			_ = wr.Flush()
			return
		}
		// Parked: Shutdown may close this connection now.
		life.busy.Store(false)
		if _, err := io.ReadFull(rd, rw.rh); err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				s.logf("sdsnet: read request header: %v", err)
			}
			return
		}
		// Request in flight: from here the loop owes the client a
		// reply, so Shutdown must not yank the socket mid-request
		// (the flag stays set until the next iteration's park).
		life.busy.Store(true)
		h, err := DecodeReqHeader(rw.rh)
		if err != nil {
			// Echo the raw seq (decoded headers zero it on error) so
			// the pipelined client stays in sync with our replies.
			rawSeq := binary.BigEndian.Uint32(rw.rh[4:8])
			s.replyRW(wr, rw, &RespHeader{Seq: rawSeq, Status: statusFromErr(err)}, nil)
			if wr.Flush() != nil {
				return
			}
			continue
		}
		// Batched frame: sub-ops carry their own QoS charges inside
		// handleBatch, so the outer header bypasses the throttle below.
		if h.Op == OpBatch {
			if !s.handleBatch(ctx, c, rd, wr, rw, backend, limits, &h, &connOps) {
				return
			}
			continue
		}
		// QoS: charge the disk aggregate, then this export's pair, for
		// the request's payload. Throttling happens before dispatch, so
		// the limiter paces the op the guest actually issued (reads paced
		// on the read axis, writes/zeroes/trim on the write axis).
		if s.Aggregate != nil || limits != nil {
			status, proceed, alive := s.throttle(ctx, limits, &h)
			if !alive {
				return // client went away mid-wait
			}
			if !proceed {
				// A rejected write must still consume its payload from
				// the socket, or the request stream desyncs.
				if h.Op == OpWrite && h.Length > 0 {
					if _, err := io.CopyN(io.Discard, rd, int64(h.Length)); err != nil {
						return
					}
				}
				s.replyRW(wr, rw, &RespHeader{Seq: h.Seq, Status: status}, nil)
				if wr.Flush() != nil {
					return
				}
				continue
			}
		}
		var payload []byte
		if h.Op == OpWrite && h.Length > 0 {
			payload = rw.getBuf(int(h.Length))
			if _, err := io.ReadFull(rd, payload); err != nil {
				s.logf("sdsnet: read request payload: %v", err)
				return
			}
		}
		start := time.Now()
		resp, out := s.dispatch(ctx, backend, &h, payload, rw)
		if m := s.Metrics; m != nil && m.Request != nil {
			connOps++
			var bin, bout uint64
			if h.Op == OpWrite {
				bin = uint64(len(payload))
			}
			if resp.Status == StatusOK {
				bout = uint64(len(out))
			}
			m.Request(h.Op, resp.Status, bin, bout, time.Since(start))
		}
		if err := s.replyRW(wr, rw, &resp, out); err != nil {
			return
		}
		// Release a large payload buffer now that the reply is in the
		// bufio writer (which copied it); getBuf reallocates on demand.
		rw.releaseLargeBufs()
		// Lazy flush: if the client has already pipelined more requests
		// into the socket, our buffered reply will leave with the write
		// syscall that services them, so an explicit flush now is one
		// syscall too many. Only flush when the reader has nothing
		// pending (the client is waiting on this reply).
		if rd.Buffered() == 0 {
			if err := wr.Flush(); err != nil {
				return
			}
		}
	}
}

// handleBatch services one OpBatch frame: count sub-ops (h.Length) read
// positionally from rd, each dispatched through the same QoS, epoch and
// metrics paths as a single request, with replies written in order. It
// reports whether the connection may continue; false means the caller
// must stop serving this connection.
//
// Sub-op replies carry Seq = sub-op index (a single request echoes its
// own seq), which is how the client detects desync.
func (s *Server) handleBatch(ctx context.Context, c net.Conn, rd *bufio.Reader, wr *bufio.Writer, rw *connRW, backend Backend, limits *qos.Pair, h *ReqHeader, connOps *uint64) bool {
	count := int(h.Length)
	if count < 1 || count > MaxBatchOps {
		s.replyRW(wr, rw, &RespHeader{Seq: h.Seq, Status: StatusInvalid}, nil)
		return wr.Flush() == nil
	}
	// anyOrder: the client asked for completion-order replies (A2).
	// Old clients never set the flag, so this stays false for them.
	anyOrder := h.Flags&FlagsBatchAnyOrder != 0
	// Replies are written straight into the bufio writer; a batch of
	// 4 KiB reads (64 × 4 KiB = 256 KiB) exceeds the 128 KiB buffer, so
	// bufio writes the excess through to the socket in chunks. That is
	// fine (and better than one syscall per sub-op), it just means the
	// big-batch case is not a single syscall.
	//
	// Consecutive reads are collected into a run and executed
	// concurrently (see runBatchReads): the client batcher funnels every
	// read for an OSD through a couple of batches, so executing their
	// sub-ops one by one would cap the device queue depth at the number
	// of in-flight batches — free on a page-cache hit, a hard throughput
	// ceiling (and head-of-line blocking behind any slow read) on an
	// O_DIRECT store. Consecutive writes are collected into a run and
	// executed concurrently the same way (runBatchWrites): the client
	// write batcher funnels every write for an OSD through a couple of
	// batches, so serial execution would cap the device write queue
	// depth the same way. Any sub-op that changes the run's op type
	// (read→write, write→read) or is neither read nor write is a
	// barrier: the pending run is executed and replied first, so a write
	// is never reordered against the reads around it. The client sends
	// the whole batch before reading replies, so buffering a run cannot
	// deadlock.
	rw.reads = rw.reads[:0]
	rw.writes = rw.writes[:0]
	for i := 0; i < count; i++ {
		if _, err := io.ReadFull(rd, rw.rh); err != nil {
			s.logf("sdsnet: read batch sub-header %d: %v", i, err)
			return false
		}
		sub, err := DecodeReqHeader(rw.rh)
		if err != nil {
			s.logf("sdsnet: bad batch sub-header %d: %v", i, err)
			return false
		}
		if sub.Op == OpBatch {
			// Nesting is not part of the protocol: the stream cannot be
			// re-aligned, so drop the connection.
			s.logf("sdsnet: nested batch at sub-op %d", i)
			return false
		}
		sub.Seq = uint32(i)
		if sub.Op == OpRead {
			// Barrier: a read after a pending write run must see the
			// written data, so reply the writes first.
			if !s.flushBatchWrites(ctx, wr, rd, rw, backend, connOps, anyOrder) {
				return false
			}
			op := batchReadOp{h: sub}
			if s.Aggregate != nil || limits != nil {
				// Charged at intake, in order: pacing is unchanged by
				// the concurrent execution below.
				status, proceed, alive := s.throttle(ctx, limits, &sub)
				if !alive {
					return false
				}
				if !proceed {
					op.resp, op.ready, op.unmetered = RespHeader{Seq: sub.Seq, Status: status}, true, true
				}
			}
			if !op.ready {
				if resp, ok := s.admit(&sub); !ok {
					op.resp, op.ready = resp, true
				}
			}
			rw.reads = append(rw.reads, op)
			continue
		}
		if sub.Op == OpWrite {
			// Barrier: a write after a pending read run must not race
			// the reads (they must see the pre-write state), so reply
			// the reads first.
			if !s.flushBatchReads(ctx, wr, rd, rw, backend, connOps, anyOrder) {
				return false
			}
			// Read the payload at intake time, in stream order. The run's
			// goroutines execute concurrently, so every payload must be
			// held simultaneously. The first write of a run reuses the
			// per-connection scratch (rw.b) — it is free here (the read
			// run uses rw.rb, and any barrier sub-op has already been
			// replied) — while each subsequent write gets its own buffer,
			// so the concurrent-execution invariant holds.
			var payload []byte
			if sub.Length > 0 {
				if len(rw.writes) == 0 {
					payload = rw.getBuf(int(sub.Length))
				} else {
					payload = make([]byte, sub.Length)
				}
				if _, err := io.ReadFull(rd, payload); err != nil {
					s.logf("sdsnet: read batch payload %d: %v", i, err)
					return false
				}
			}
			op := batchWriteOp{h: sub, payload: payload}
			if s.Aggregate != nil || limits != nil {
				// Charged at intake, in order: pacing is unchanged by
				// the concurrent execution below.
				status, proceed, alive := s.throttle(ctx, limits, &sub)
				if !alive {
					return false
				}
				if !proceed {
					op.resp, op.ready, op.unmetered = RespHeader{Seq: sub.Seq, Status: status}, true, true
				}
			}
			if !op.ready {
				if resp, ok := s.admit(&sub); !ok {
					op.resp, op.ready = resp, true
				}
			}
			rw.writes = append(rw.writes, op)
			continue
		}
		// Barrier: reply the pending read and write runs before any
		// other sub-op runs.
		if !s.flushBatchReads(ctx, wr, rd, rw, backend, connOps, anyOrder) {
			return false
		}
		if !s.flushBatchWrites(ctx, wr, rd, rw, backend, connOps, anyOrder) {
			return false
		}
		// No payload: OpWrite sub-ops are collected into the write run
		// above, so the barrier path only sees non-write ops.
		if s.Aggregate != nil || limits != nil {
			status, proceed, alive := s.throttle(ctx, limits, &sub)
			if !alive {
				return false
			}
			if !proceed {
				s.replyRW(wr, rw, &RespHeader{Seq: sub.Seq, Status: status}, nil)
				continue
			}
		}
		start := time.Now()
		resp, out := s.dispatch(ctx, backend, &sub, nil, rw)
		if m := s.Metrics; m != nil && m.Request != nil {
			*connOps++
			var bout uint64
			if resp.Status == StatusOK {
				bout = uint64(len(out))
			}
			m.Request(sub.Op, resp.Status, 0, bout, time.Since(start))
		}
		if err := s.replyRW(wr, rw, &resp, out); err != nil {
			return false
		}
		// Flush whenever the client may already be blocked waiting: the
		// sub-op replies leave in order, and a pipelined reader lets us
		// defer (see the lazy flush in the request loop).
		if i%8 == 7 && rd.Buffered() == 0 {
			if err := wr.Flush(); err != nil {
				return false
			}
		}
	}
	if !s.flushBatchReads(ctx, wr, rd, rw, backend, connOps, anyOrder) {
		return false
	}
	if !s.flushBatchWrites(ctx, wr, rd, rw, backend, connOps, anyOrder) {
		return false
	}
	return wr.Flush() == nil
}

// batchReadOp is one OpRead sub-op of a pending batch run.
type batchReadOp struct {
	h         ReqHeader
	off       int // offset of this op's destination in connRW.rb
	resp      RespHeader
	out       []byte
	took      time.Duration
	ready     bool // resp is final (throttled / not admitted): do not execute
	unmetered bool // throttle reject: not a served request (no Metrics.Request)
}

// batchReadAlign keeps every sub-read destination 512-byte aligned inside
// the shared run buffer, so an O_DIRECT store reads straight into it
// instead of bouncing (the run buffer itself is page-aligned).
const batchReadAlign = 512

// batchWriteOp is one OpWrite sub-op of a pending batch write run. Unlike
// the read run (which shares one destination buffer), each write op owns
// its payload buffer: the payloads are read from the socket at intake
// time (in stream order) and must all be held simultaneously until the
// run is flushed, so a single shared scratch cannot serve them.
type batchWriteOp struct {
	h         ReqHeader
	payload   []byte // per-op payload (read from the socket at intake)
	resp      RespHeader
	took      time.Duration
	ready     bool // resp is final (throttled / not admitted): do not execute
	unmetered bool // throttle reject: not a served request (no Metrics.Request)
}

// flushBatchReads executes the pending read run (concurrently when it
// holds more than one op) and writes the replies. In in-order mode
// (anyOrder=false) replies are written in sub-op order. In any-order
// mode (anyOrder=true) replies are written in completion order: each
// sub-read's reply is sent as soon as its I/O finishes, so a single slow
// read does not block the others. It reports whether the connection may
// continue.
func (s *Server) flushBatchReads(ctx context.Context, wr *bufio.Writer, rd *bufio.Reader, rw *connRW, backend Backend, connOps *uint64, anyOrder bool) bool {
	ops := rw.reads
	if len(ops) == 0 {
		return true
	}
	rw.reads = rw.reads[:0]
	// Release the batch destination buffer once every reply has been
	// written to wr (bufio copies the payload), so a burst of large reads
	// doesn't pin the peak RSS for the connection's lifetime. readBuf
	// reallocates on the next batch.
	defer rw.releaseLargeBufs()
	m := s.Metrics

	if anyOrder {
		done := make(chan int, len(ops))
		s.runBatchReads(ctx, backend, rw, ops, done)
		var flushErr error
		for idx := range done {
			if flushErr != nil {
				continue // connection dead; drain to let goroutines finish
			}
			op := &ops[idx]
			if m != nil && m.Request != nil && !op.unmetered {
				*connOps++
				var bout uint64
				if op.resp.Status == StatusOK {
					bout = uint64(len(op.out))
				}
				m.Request(OpRead, op.resp.Status, 0, bout, op.took)
			}
			if err := s.replyRW(wr, rw, &op.resp, op.out); err != nil {
				flushErr = err
				continue
			}
			op.out = nil
			if rd.Buffered() == 0 {
				if err := wr.Flush(); err != nil {
					flushErr = err
				}
			}
		}
		return flushErr == nil
	}

	// In-order path.
	s.runBatchReads(ctx, backend, rw, ops, nil)
	for i := range ops {
		op := &ops[i]
		if m != nil && m.Request != nil && !op.unmetered {
			*connOps++
			var bout uint64
			if op.resp.Status == StatusOK {
				bout = uint64(len(op.out))
			}
			m.Request(OpRead, op.resp.Status, 0, bout, op.took)
		}
		if err := s.replyRW(wr, rw, &op.resp, op.out); err != nil {
			return false
		}
		if op.h.Seq%8 == 7 && rd.Buffered() == 0 {
			if err := wr.Flush(); err != nil {
				return false
			}
		}
		op.out = nil
	}
	return true
}

// runBatchReads fills in resp/out for every executable op. When done is
// nil (in-order mode) a single op runs inline (the QD1 path stays
// goroutine- and allocation-free) and the rest fan out one goroutine per
// op; the call blocks until every op is done. When done is non-nil
// (any-order mode) every op runs in its own goroutine and sends its
// index on done as soon as it completes; a final goroutine closes done
// after all are done, and the call returns immediately so the caller can
// stream replies in completion order.
func (s *Server) runBatchReads(ctx context.Context, backend Backend, rw *connRW, ops []batchReadOp, done chan int) {
	total := 0
	for i := range ops {
		if ops[i].ready {
			continue
		}
		ops[i].off = total
		total += (int(ops[i].h.Length) + batchReadAlign - 1) &^ (batchReadAlign - 1)
	}
	buf := rw.readBuf(total)
	if done == nil {
		var first *batchReadOp
		var wg sync.WaitGroup
		for i := range ops {
			op := &ops[i]
			if op.ready {
				continue
			}
			if first == nil {
				first = op
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.execReadOp(ctx, backend, buf, op)
			}()
		}
		if first != nil {
			s.execReadOp(ctx, backend, buf, first)
		}
		wg.Wait()
		return
	}
	// Any-order: every op in its own goroutine, signal via done.
	var wg sync.WaitGroup
	for i := range ops {
		op := &ops[i]
		if op.ready {
			done <- i
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			s.execReadOp(ctx, backend, buf, op)
			done <- idx
		}(i)
	}
	go func() {
		wg.Wait()
		close(done)
	}()
}

// execReadOp reads one sub-read into its slice of the shared batch buffer
// and fills in resp. It is a method (not a closure) so the single-op
// in-order path (QD1) does not pay for a heap-allocated closure object on
// every batch.
func (s *Server) execReadOp(ctx context.Context, backend Backend, buf []byte, op *batchReadOp) {
	n := int(op.h.Length)
	start := time.Now()
	op.resp, op.out = s.readInto(ctx, backend, &op.h, buf[op.off:op.off+n:op.off+n])
	op.took = time.Since(start)
}

// flushBatchWrites executes the pending write run (concurrently when it
// holds more than one op) and writes the replies. In in-order mode
// (anyOrder=false) replies are written in sub-op order. In any-order mode
// (anyOrder=true) replies are written in completion order: each sub-write's
// reply is sent as soon as its I/O finishes, so a single slow write does not
// block the others. It reports whether the connection may continue.
// The first op's payload may be the per-connection scratch (rw.b), so
// release large scratch buffers once the run is fully replied,
// mirroring flushBatchReads.
func (s *Server) flushBatchWrites(ctx context.Context, wr *bufio.Writer, rd *bufio.Reader, rw *connRW, backend Backend, connOps *uint64, anyOrder bool) bool {
	defer rw.releaseLargeBufs()
	ops := rw.writes
	if len(ops) == 0 {
		return true
	}
	rw.writes = rw.writes[:0]
	m := s.Metrics

	if anyOrder {
		done := make(chan int, len(ops))
		s.runBatchWrites(ctx, backend, ops, done)
		var flushErr error
		for idx := range done {
			if flushErr != nil {
				continue // connection dead; drain to let goroutines finish
			}
			op := &ops[idx]
			if m != nil && m.Request != nil && !op.unmetered {
				*connOps++
				m.Request(OpWrite, op.resp.Status, uint64(len(op.payload)), 0, op.took)
			}
			if err := s.replyRW(wr, rw, &op.resp, nil); err != nil {
				flushErr = err
				continue
			}
			op.payload = nil
			if rd.Buffered() == 0 {
				if err := wr.Flush(); err != nil {
					flushErr = err
				}
			}
		}
		return flushErr == nil
	}

	// In-order path.
	s.runBatchWrites(ctx, backend, ops, nil)
	for i := range ops {
		op := &ops[i]
		if m != nil && m.Request != nil && !op.unmetered {
			*connOps++
			m.Request(OpWrite, op.resp.Status, uint64(len(op.payload)), 0, op.took)
		}
		if err := s.replyRW(wr, rw, &op.resp, nil); err != nil {
			return false
		}
		if op.h.Seq%8 == 7 && rd.Buffered() == 0 {
			if err := wr.Flush(); err != nil {
				return false
			}
		}
		op.payload = nil
	}
	return true
}

// runBatchWrites fills in resp for every executable op. When done is nil
// (in-order mode) a single op runs inline (the QD1 path stays goroutine- and
// allocation-free) and the rest fan out one goroutine per op; the call blocks
// until every op is done. When done is non-nil (any-order mode) every op runs
// in its own goroutine and sends its index on done as soon as it completes; a
// final goroutine closes done after all are done, and the call returns
// immediately so the caller can stream replies in completion order.
//
// The sub-writes of a run execute concurrently. Two sub-writes to the same
// (OID, offset) range in one run therefore race and the last to finish
// wins. That is safe at the store level (Store.WriteAt serialises all
// shared state under its mutex) and matches what concurrent single-op
// writes to the same object would already do; the client write batcher
// groups by (volume, OSD) and a single client batch is the only writer to
// an OSD, so this only ever combines writes the client already issued
// concurrently.
func (s *Server) runBatchWrites(ctx context.Context, backend Backend, ops []batchWriteOp, done chan int) {
	if done == nil {
		var first *batchWriteOp
		var wg sync.WaitGroup
		for i := range ops {
			op := &ops[i]
			if op.ready {
				continue
			}
			if first == nil {
				first = op
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.execWriteOp(ctx, backend, op)
			}()
		}
		if first != nil {
			s.execWriteOp(ctx, backend, first)
		}
		wg.Wait()
		return
	}
	// Any-order: every op in its own goroutine, signal via done.
	var wg sync.WaitGroup
	for i := range ops {
		op := &ops[i]
		if op.ready {
			done <- i
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			s.execWriteOp(ctx, backend, op)
			done <- idx
		}(i)
	}
	go func() {
		wg.Wait()
		close(done)
	}()
}

// execWriteOp fills in resp for one sub-write. It is a method (not a
// closure) so the single-op in-order path (QD1) does not pay for a
// heap-allocated closure object on every batch.
func (s *Server) execWriteOp(ctx context.Context, backend Backend, op *batchWriteOp) {
	start := time.Now()
	if len(op.payload) != int(op.h.Length) {
		op.resp = RespHeader{Seq: op.h.Seq, Status: StatusInvalid}
	} else if err := backend.WriteAt(ctx, op.h.OID, op.h.Offset, op.payload); err != nil {
		op.resp = RespHeader{Seq: op.h.Seq, Status: statusFromErr(err)}
	} else if op.h.Flags&FlagsFUA != 0 {
		if err := backend.Sync(ctx); err != nil {
			op.resp = RespHeader{Seq: op.h.Seq, Status: statusFromErr(err)}
		} else {
			op.resp = RespHeader{Seq: op.h.Seq, Status: StatusOK, Value: uint64(op.h.Length)}
		}
	} else {
		op.resp = RespHeader{Seq: op.h.Seq, Status: StatusOK, Value: uint64(op.h.Length)}
	}
	op.took = time.Since(start)
}

// keepConnBuf is the cap above which a per-connection payload buffer is
// released back to the GC once it is no longer in use. A burst of large
// reads/writes would otherwise pin the peak RSS for the whole life of the
// connection; getBuf/readBuf reallocate on the next large op.
const keepConnBuf = 1 << 20

// connRW holds per-connection reusable wire buffers (see handle).
type connRW struct {
	rh  []byte // request header scratch
	hdr []byte // response header scratch
	b   []byte // payload scratch (write payload / read reply), grown on demand

	// Batch read runs (handleBatch): the pending sub-reads and the shared
	// destination buffer they are sliced from. Separate from b, which a
	// barrier sub-op (write payload) reuses while a run is not pending.
	reads  []batchReadOp
	rb     []byte
	writes []batchWriteOp // pending batch write run (per-op payloads)
}

func (rw *connRW) getBuf(n int) []byte {
	if cap(rw.b) >= n {
		return rw.b[:n]
	}
	rw.b = make([]byte, n)
	return rw.b
}

// readBuf returns the batch-run destination buffer. Capacity is rounded
// to whole pages: every Go size class that is a multiple of 4 KiB (and
// every large allocation) is page-aligned, which the O_DIRECT zero-copy
// path relies on.
func (rw *connRW) readBuf(n int) []byte {
	if cap(rw.rb) >= n {
		return rw.rb[:n]
	}
	rw.rb = make([]byte, (n+4095)&^4095)
	return rw.rb[:n]
}

// releaseLargeBufs drops any payload buffer that has grown past
// keepConnBuf so a burst of large I/O doesn't pin the peak RSS for the
// connection's lifetime. Both buffers are reallocated on demand by
// getBuf/readBuf; releasing one that is already small (or unused) is a
// no-op, so this is safe to call from either the single-request path or
// the batch path.
func (rw *connRW) releaseLargeBufs() {
	if cap(rw.b) > keepConnBuf {
		rw.b = nil
	}
	if cap(rw.rb) > keepConnBuf {
		rw.rb = nil
	}
}

// throttle charges the QoS limiters for one request: the disk
// aggregate first (the device ceiling), then the export's pair.
// proceed=false means reply with status (the export's limiter is
// closed — the volume is going away); alive=false means the client
// context was cancelled while waiting and the connection should drop.
func (s *Server) throttle(ctx context.Context, limits *qos.Pair, h *ReqHeader) (status Status, proceed, alive bool) {
	read := h.Op == OpRead || h.Op == OpStat || h.Op == OpStatInfo
	n := uint64(h.Length)
	if h.Op == OpSync || h.Op == OpRemove {
		n = 0 // a flush or an unlink costs an op, not bytes
	}
	wait := func(lim *qos.Limiter) (ok, alive bool) {
		if lim == nil {
			return true, true
		}
		if err := lim.Wait(ctx, n); err != nil {
			if errors.Is(err, qos.ErrClosed) {
				return false, true
			}
			return false, false // ctx done: the client is gone
		}
		return true, true
	}
	if s.Aggregate != nil {
		lim := s.Aggregate.Write
		if read {
			lim = s.Aggregate.Read
		}
		if ok, al := wait(lim); !al {
			return 0, false, false
		} else if !ok {
			return StatusIO, false, true
		}
	}
	if limits != nil {
		lim := limits.Write
		if read {
			lim = limits.Read
		}
		if ok, al := wait(lim); !al {
			return 0, false, false
		} else if !ok {
			return StatusIO, false, true
		}
	}
	return StatusOK, true, true
}

// dispatch executes one request. The returned out slice (read payload)
// is streamed by the caller right after the response header.
func (s *Server) dispatch(ctx context.Context, backend Backend, h *ReqHeader, payload []byte, rw *connRW) (RespHeader, []byte) {
	if resp, ok := s.admit(h); !ok {
		return resp, nil
	}
	switch h.Op {
	case OpPing:
		return RespHeader{Seq: h.Seq, Status: StatusOK}, nil

	case OpRead:
		return s.readInto(ctx, backend, h, rw.getBuf(int(h.Length)))
	}
	return s.dispatchMut(ctx, backend, h, payload, rw)
}

// admit applies the request-independent gates every op passes before it
// reaches the backend: the payload cap, read-only mode and epoch fencing.
// ok=false means resp is the final reply.
func (s *Server) admit(h *ReqHeader) (resp RespHeader, ok bool) {
	if h.Length > MaxPayload {
		return RespHeader{Seq: h.Seq, Status: StatusTooBig}, false
	}
	if s.ReadOnly {
		switch h.Op {
		case OpWrite, OpWriteZeroes, OpTrim, OpSync, OpRemove:
			return RespHeader{Seq: h.Seq, Status: StatusReadOnly}, false
		}
	}
	// Epoch fencing: a node that has been replaced (its epoch is below
	// the cluster's floor) must not be used; the reply tells the client
	// the epoch it needs to advance to. Reads are fenced too: after a
	// placement change an old target may no longer hold the
	// authoritative replica, and the StatusStale reply is what drives
	// clients to rebuild their map.
	if min := s.minEpoch.Load(); min != 0 && h.Epoch < min {
		// OpStat is deliberately not fenced: recovery diagnostics must
		// work against any replica, and a stat cannot corrupt anything.
		switch h.Op {
		case OpRead, OpWrite, OpWriteZeroes, OpTrim, OpSync, OpRemove:
			s.logf("sdsnet: stale request epoch %d < %d (op %s oid %d)", h.Epoch, min, h.Op, h.OID)
			return RespHeader{Seq: h.Seq, Status: StatusStale, Value: uint64(min)}, false
		}
	}
	return RespHeader{}, true
}

// readInto serves an admitted OpRead into buf (len(buf) == h.Length).
// It touches no per-connection state, so the batch path runs several
// of these concurrently, each into its own slice.
func (s *Server) readInto(ctx context.Context, backend Backend, h *ReqHeader, buf []byte) (RespHeader, []byte) {
	n, err := backend.ReadAt(ctx, h.OID, h.Offset, buf)
	switch {
	case err == nil:
		return RespHeader{Seq: h.Seq, Status: StatusOK, Value: uint64(n)}, buf[:n]
	case errors.Is(err, os.ErrNotExist):
		return RespHeader{Seq: h.Seq, Status: StatusNotFound}, nil
	case errors.Is(err, io.EOF) && n > 0:
		// Partial read up to the (sparse) end of the object.
		return RespHeader{Seq: h.Seq, Status: StatusOK, Value: uint64(n)}, buf[:n]
	case errors.Is(err, io.EOF):
		return RespHeader{Seq: h.Seq, Status: StatusEOF}, nil
	default:
		return RespHeader{Seq: h.Seq, Status: statusFromErr(err)}, nil
	}
}

// dispatchMut executes an admitted non-read op (writes, metadata, stat).
func (s *Server) dispatchMut(ctx context.Context, backend Backend, h *ReqHeader, payload []byte, rw *connRW) (RespHeader, []byte) {
	switch h.Op {
	case OpWrite:
		if len(payload) != int(h.Length) {
			return RespHeader{Seq: h.Seq, Status: StatusInvalid}, nil
		}
		if err := backend.WriteAt(ctx, h.OID, h.Offset, payload); err != nil {
			return RespHeader{Seq: h.Seq, Status: statusFromErr(err)}, nil
		}
		if h.Flags&FlagsFUA != 0 {
			if err := backend.Sync(ctx); err != nil {
				return RespHeader{Seq: h.Seq, Status: statusFromErr(err)}, nil
			}
		}
		return RespHeader{Seq: h.Seq, Status: StatusOK, Value: uint64(h.Length)}, nil

	case OpWriteZeroes:
		if err := backend.WriteZeroes(ctx, h.OID, h.Offset, uint64(h.Length), h.Flags&FlagsHole != 0); err != nil {
			return RespHeader{Seq: h.Seq, Status: statusFromErr(err)}, nil
		}
		if h.Flags&FlagsFUA != 0 {
			if err := backend.Sync(ctx); err != nil {
				return RespHeader{Seq: h.Seq, Status: statusFromErr(err)}, nil
			}
		}
		return RespHeader{Seq: h.Seq, Status: StatusOK, Value: uint64(h.Length)}, nil

	case OpTrim:
		if err := backend.WriteZeroes(ctx, h.OID, h.Offset, uint64(h.Length), true); err != nil {
			return RespHeader{Seq: h.Seq, Status: statusFromErr(err)}, nil
		}
		return RespHeader{Seq: h.Seq, Status: StatusOK, Value: uint64(h.Length)}, nil

	case OpSync:
		if err := backend.Sync(ctx); err != nil {
			return RespHeader{Seq: h.Seq, Status: statusFromErr(err)}, nil
		}
		return RespHeader{Seq: h.Seq, Status: StatusOK}, nil

	case OpRemove:
		if err := backend.Remove(ctx, h.OID); err != nil {
			return RespHeader{Seq: h.Seq, Status: statusFromErr(err)}, nil
		}
		return RespHeader{Seq: h.Seq, Status: StatusOK}, nil

	case OpStat:
		size, err := backend.Stat(ctx, h.OID)
		if err != nil {
			return RespHeader{Seq: h.Seq, Status: statusFromErr(err)}, nil
		}
		return RespHeader{Seq: h.Seq, Status: StatusOK, Value: size}, nil

	case OpStatInfo:
		si, ok := backend.(statInfoer)
		if !ok {
			return RespHeader{Seq: h.Seq, Status: StatusNotSupp}, nil
		}
		_, alloc, err := si.StatInfo(ctx, h.OID)
		if err != nil {
			return RespHeader{Seq: h.Seq, Status: statusFromErr(err)}, nil
		}
		return RespHeader{Seq: h.Seq, Status: StatusOK, Value: alloc}, nil

	case OpStatFS:
		sf, ok := backend.(statFSer)
		if !ok {
			return RespHeader{Seq: h.Seq, Status: StatusNotSupp}, nil
		}
		usage, free, total, err := sf.StatFS(ctx)
		if err != nil {
			return RespHeader{Seq: h.Seq, Status: statusFromErr(err)}, nil
		}
		out := rw.getBuf(24)
		binary.BigEndian.PutUint64(out[0:8], usage)
		binary.BigEndian.PutUint64(out[8:16], free)
		binary.BigEndian.PutUint64(out[16:24], total)
		return RespHeader{Seq: h.Seq, Status: StatusOK}, out
	}
	return RespHeader{Seq: h.Seq, Status: StatusNotSupp}, nil
}

func (s *Server) reply(c net.Conn, h *RespHeader) error {
	var b [RespHeaderSize]byte
	h.Encode(b[:])
	_, err := c.Write(b[:])
	return err
}

// replyRW writes one response on per-connection scratch: zero
// allocations per reply (a stack [RespHeaderSize]byte handed to
// bufio.Writer escapes to the heap).
func (s *Server) replyRW(w *bufio.Writer, rw *connRW, h *RespHeader, out []byte) error {
	h.Encode(rw.hdr)
	if _, err := w.Write(rw.hdr); err != nil {
		return err
	}
	if len(out) > 0 {
		if _, err := w.Write(out); err != nil {
			return err
		}
	}
	return nil
}

// statusFromErr maps backend and framing errors onto wire statuses.
func statusFromErr(err error) Status {
	switch {
	case err == nil:
		return StatusOK
	case errors.Is(err, ErrTooBig):
		return StatusTooBig
	case errors.Is(err, ErrProtocol), errors.Is(err, ErrShortHeader):
		return StatusInvalid
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return StatusEOF
	case errors.Is(err, os.ErrNotExist):
		return StatusNotFound
	case errors.Is(err, syscall.ENOSPC), errors.Is(err, syscall.EDQUOT):
		// store.ErrNoSpace wraps the raw errno, so a full disk (or a
		// quota) reaches the client as StatusNoSpace, not StatusIO.
		return StatusNoSpace
	default:
		return StatusIO
	}
}

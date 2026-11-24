package sdsnet

import (
	"context"
	"encoding/binary"
	"time"

	"github.com/unistack-org/storage/pkg/qos"
)

// Direct is an in-process call path into a Server: the same admission,
// QoS, epoch fencing, dispatch and metrics as a wire request, without the
// socket, framing or a serving goroutine. Reads land straight in the
// caller's buffer. A Pool with Direct set never dials a connection: every
// op is a plain function call into the server's request path.
type Direct struct {
	s       *Server
	backend Backend
	limits  *qos.Pair
}

// Direct resolves export like a handshake does (lookup + Limits) and
// returns the in-process call path for it. An unknown export is an error
// (the handshake would answer StatusUnknown).
func (s *Server) Direct(export string) (*Direct, error) {
	backend, ok := s.lookup(export)
	if !ok {
		return nil, &Error{Op: 0, Status: StatusUnknown}
	}
	var limits *qos.Pair
	if s.Limits != nil {
		limits = s.Limits(export)
	}
	return &Direct{s: s, backend: backend, limits: limits}, nil
}

// Do executes one request in-process. It mirrors the per-request work of
// the connection loop (handle): the draining check, the QoS throttle,
// admit (payload cap / read-only / epoch fencing), dispatch, and the
// per-request metric.
//
// For OpRead, out must be at least h.Length long and receives the data;
// the returned int is the byte count (also in resp.Value). For OpWrite,
// payload is the data to write. For OpStatFS, out must be at least 24
// bytes and receives the usage/free/total payload; the returned int is 24.
// Do never retains out or payload after returning.
//
// Do registers the call as in-flight before its draining check and
// unregisters it on return, so Shutdown and Close do not return while a
// direct call is still running: a call started before the stop completes
// before the server (and the store behind it) is closed.
func (d *Direct) Do(ctx context.Context, h *ReqHeader, payload, out []byte) (RespHeader, int) {
	d.s.directEnter()
	defer d.s.directLeave()
	// Graceful drain: the server is shutting down. A wire connection would
	// just close here; in-process we answer StatusIO so the client retries
	// on another replica.
	if d.s.draining.Load() {
		return RespHeader{Seq: h.Seq, Status: StatusIO}, 0
	}
	// QoS: charge the disk aggregate, then this export's pair, before
	// dispatch — exactly as handle does.
	if d.s.Aggregate != nil || d.limits != nil {
		status, proceed, alive := d.s.throttle(ctx, d.limits, h)
		if !alive {
			// ctx cancelled while waiting: the caller is gone.
			return RespHeader{Seq: h.Seq, Status: StatusIO}, 0
		}
		if !proceed {
			return RespHeader{Seq: h.Seq, Status: status}, 0
		}
	}
	start := time.Now()
	var resp RespHeader
	var data []byte
	if r, ok := d.s.admit(h); !ok {
		resp = r
	} else {
		switch h.Op {
		case OpPing:
			resp = RespHeader{Seq: h.Seq, Status: StatusOK}
		case OpRead:
			resp, data = d.s.readInto(ctx, d.backend, h, out[:h.Length])
		default:
			// A per-call scratch (stack-allocated; it does not escape
			// dispatchMut) for the one op that needs a server buffer:
			// OpStatFS writes its 24-byte payload into rw.getBuf.
			var rw connRW
			resp, data = d.s.dispatchMut(ctx, d.backend, h, payload, &rw)
		}
	}
	if m := d.s.Metrics; m != nil && m.Request != nil {
		var bin, bout uint64
		if h.Op == OpWrite {
			bin = uint64(len(payload))
		}
		if resp.Status == StatusOK {
			bout = uint64(len(data))
		}
		m.Request(h.Op, resp.Status, bin, bout, time.Since(start))
	}
	// OpRead already landed in out (readInto wrote into out[:h.Length]);
	// report its byte count. OpStatFS wrote its 24 bytes into a server
	// buffer; copy them into the caller's out.
	n := 0
	if resp.Status == StatusOK {
		switch h.Op {
		case OpRead:
			n = int(resp.Value)
		case OpStatFS:
			n = copy(out, data)
		}
	}
	return resp, n
}

// directCall runs one in-process request through pp.Direct, mirroring the
// per-op bookkeeping of a pooled wire op (inflight/ops counters) and
// stamping the pool's placement epoch. h carries the op fields (Op/OID/
// Offset/Length/Flags); Seq is left 0 (in-process requests are not
// pipelined, so no sequence is needed).
func (pp *Pool) directCall(ctx context.Context, h *ReqHeader, payload, out []byte) (RespHeader, int) {
	h.Epoch = pp.epoch.Load()
	pp.inflight.Add(1)
	pp.ops.Add(1)
	rh, n := pp.Direct.Do(ctx, h, payload, out)
	pp.inflight.Add(-1)
	return rh, n
}

// directErr maps a non-OK response onto the same *Error Conn.do returns.
func directErr(h *ReqHeader, rh RespHeader) error {
	return &Error{Op: h.Op, Status: rh.Status, Value: rh.Value}
}

// directPing runs an in-process ping.
func (pp *Pool) directPing(ctx context.Context) error {
	var h ReqHeader
	h.Op = OpPing
	rh, _ := pp.directCall(ctx, &h, nil, nil)
	if rh.Status != StatusOK {
		return directErr(&h, rh)
	}
	return nil
}

// directRead runs an in-process read into p.
func (pp *Pool) directRead(ctx context.Context, oid, off uint64, p []byte) (int, error) {
	var h ReqHeader
	h.Op, h.OID, h.Offset, h.Length = OpRead, oid, off, uint32(len(p))
	rh, n := pp.directCall(ctx, &h, nil, p)
	if rh.Status != StatusOK {
		return 0, directErr(&h, rh)
	}
	return n, nil
}

// directWrite runs an in-process write.
func (pp *Pool) directWrite(ctx context.Context, oid, off uint64, p []byte, fua bool) error {
	var h ReqHeader
	h.Op, h.OID, h.Offset, h.Length = OpWrite, oid, off, uint32(len(p))
	if fua {
		h.Flags |= FlagsFUA
	}
	rh, _ := pp.directCall(ctx, &h, p, nil)
	if rh.Status != StatusOK {
		return directErr(&h, rh)
	}
	return nil
}

// directWriteZeroes runs an in-process write-zeroes.
func (pp *Pool) directWriteZeroes(ctx context.Context, oid, off, n uint64, hole, fua bool) error {
	var h ReqHeader
	h.Op, h.OID, h.Offset, h.Length = OpWriteZeroes, oid, off, uint32(n)
	if hole {
		h.Flags |= FlagsHole
	}
	if fua {
		h.Flags |= FlagsFUA
	}
	rh, _ := pp.directCall(ctx, &h, nil, nil)
	if rh.Status != StatusOK {
		return directErr(&h, rh)
	}
	return nil
}

// directTrim runs an in-process trim (see Conn.Trim).
func (pp *Pool) directTrim(ctx context.Context, oid, off, n uint64) error {
	var h ReqHeader
	h.Op, h.OID, h.Offset, h.Length = OpTrim, oid, off, uint32(n)
	rh, _ := pp.directCall(ctx, &h, nil, nil)
	if rh.Status != StatusOK {
		return directErr(&h, rh)
	}
	return nil
}

// directSync runs an in-process sync.
func (pp *Pool) directSync(ctx context.Context) error {
	var h ReqHeader
	h.Op = OpSync
	rh, _ := pp.directCall(ctx, &h, nil, nil)
	if rh.Status != StatusOK {
		return directErr(&h, rh)
	}
	return nil
}

// directRemove runs an in-process remove.
func (pp *Pool) directRemove(ctx context.Context, oid uint64) error {
	var h ReqHeader
	h.Op, h.OID = OpRemove, oid
	rh, _ := pp.directCall(ctx, &h, nil, nil)
	if rh.Status != StatusOK {
		return directErr(&h, rh)
	}
	return nil
}

// directStat runs an in-process stat (see Conn.Stat).
func (pp *Pool) directStat(ctx context.Context, oid uint64) (uint64, bool, error) {
	var h ReqHeader
	h.Op, h.OID = OpStat, oid
	rh, _ := pp.directCall(ctx, &h, nil, nil)
	switch {
	case rh.Status == StatusOK:
		return rh.Value, true, nil
	case rh.Status == StatusNotFound:
		return 0, false, nil
	default:
		return 0, false, directErr(&h, rh)
	}
}

// directStatInfo runs an in-process allocated-bytes stat (see Conn.StatInfo).
func (pp *Pool) directStatInfo(ctx context.Context, oid uint64) (uint64, bool, error) {
	var h ReqHeader
	h.Op, h.OID = OpStatInfo, oid
	rh, _ := pp.directCall(ctx, &h, nil, nil)
	switch {
	case rh.Status == StatusOK:
		return rh.Value, true, nil
	case rh.Status == StatusNotFound:
		return 0, false, nil
	default:
		return 0, false, directErr(&h, rh)
	}
}

// directStatDisk runs an in-process filesystem stat (see Conn.StatDisk).
func (pp *Pool) directStatDisk(ctx context.Context) (usage, free, total uint64, err error) {
	var h ReqHeader
	var sfs [24]byte
	h.Op = OpStatFS
	rh, _ := pp.directCall(ctx, &h, nil, sfs[:])
	if rh.Status != StatusOK {
		return 0, 0, 0, directErr(&h, rh)
	}
	return binary.BigEndian.Uint64(sfs[0:8]), binary.BigEndian.Uint64(sfs[8:16]), binary.BigEndian.Uint64(sfs[16:24]), nil
}

// directBatchEach runs a batch in-process: each sub-op goes through Do
// sequentially (a local OSD needs no batching — it saves syscalls that
// are already gone), filling results positionally and invoking each(i)
// after each, exactly like Conn.BatchEach.
func (pp *Pool) directBatchEach(ctx context.Context, reqs []BatchReq, results []BatchResult, each func(i int)) error {
	if len(reqs) == 0 || len(reqs) > MaxBatchOps || len(results) != len(reqs) {
		return ErrProtocol
	}
	for i := range reqs {
		if !allowedBatchOp(reqs[i].Op) {
			return ErrProtocol
		}
	}
	pp.inflight.Add(1)
	pp.ops.Add(1)
	defer pp.inflight.Add(-1)
	for i := range reqs {
		r := &reqs[i]
		var h ReqHeader
		h.Op, h.Flags, h.OID, h.Offset, h.Length = r.Op, r.Flags, r.OID, r.Offset, r.subLength()
		h.Epoch = pp.epoch.Load()
		var payload, out []byte
		if r.Op == OpWrite {
			payload = r.Payload
		}
		if r.Op == OpRead {
			out = r.P
		}
		rh, _ := pp.Direct.Do(ctx, &h, payload, out)
		results[i].Status = rh.Status
		results[i].Value = rh.Value
		if rh.Status != StatusOK {
			results[i].Err = &Error{Seq: uint32(i), Op: r.Op, Status: rh.Status, Value: rh.Value}
		} else {
			results[i].Err = nil
		}
		if each != nil {
			each(i)
		}
	}
	return nil
}

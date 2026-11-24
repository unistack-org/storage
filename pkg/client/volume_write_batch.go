// volume_write_batch.go — transparent write micro-batching.
//
// The VDUSE/NBD data paths drive dozens of parallel 4K writes through
// Volume.WriteAt. One chunk = one request = one round-trip per replica,
// and at high queue depth the per-request syscalls (one write + one read
// per op) dominate. The write batcher coalesces concurrently in-flight
// chunk writes aimed at the SAME OSD into one sdsnet OpBatch round-trip:
// N payload-carrying requests per two syscalls.
//
// Unlike the read batcher, writes are batched even for snapshot-backed
// volumes: the copy-on-write chain walk lives in the OSD backend, not the
// client, so the client-side batcher is transparent to it.
//
// Structure: one collector goroutine per (volume, OSD), mirroring the
// read batcher. A write enqueues a slot and parks on its reply channel;
// the collector dispatches when the window fills, the window timer
// expires, or the volume starts closing. Each dispatch is exactly ONE
// round-trip against that OSD.
//
// Payload ownership: the slot carries a pointer into the shared
// refcounted payload buffer (quorumWrite's pl.b). The enqueuing
// goroutine (the replica worker) is blocked on s.reply until the batch
// worker posts the result, so the payload is guaranteed alive for the
// entire window — no extra refcount is needed.
//
// SDS_CLIENT_BATCH=0 disables the coalescing (A/B benchmark switch);
// it never changes behaviour, only batching.

package client

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/unistack-org/storage/pkg/placement"
	"github.com/unistack-org/storage/pkg/sdsnet"
)

// Write batch coalescing counters, for tests and for a pprof/health
// readout: dispatches counts round-trips, slots counts chunk writes
// served. slots/dispatch is the average window fill.
var (
	writeBatchDispatches atomic.Int64
	writeBatchSlots      atomic.Int64
)

// WriteBatchStats reports (round-trips, chunk writes served since
// process start) for the write micro-batcher.
func WriteBatchStats() (dispatches, slots int64) {
	return writeBatchDispatches.Load(), writeBatchSlots.Load()
}

// writeBatchSlot is one chunk write handed to a collector for one OSD.
// Slots circulate through the owning group's free list. The buffered
// reply channel is the ownership token: whoever receives a posted
// reply recycles the slot (the submitter normally; dispatch itself
// when the submitter walked away), so a slot is put back exactly once
// and its channel is always empty on pool entry.
type writeBatchSlot struct {
	oid     uint64
	inObj   uint64
	payload []byte // write payload (nil for WriteZeroes)
	n       uint64 // length (for WriteZeroes; for data writes, len(payload))
	hole    bool   // true for WriteZeroes
	sparse  bool   // true for WriteZeroes with hole
	reply   chan writeBatchSlotResult
	// abandoned is set by the submitter when it stops waiting (ctx
	// cancel, volume closing). The dispatch then drops the write:
	// the payload is not sent, so a late dispatch can never write
	// into a buffer the caller has reused.
	abandoned atomic.Bool
}

type writeBatchSlotResult struct {
	status sdsnet.Status
	// transport is set when the whole round-trip failed. The caller
	// treats it exactly like a Conn.Write transport error (noteFailure
	// + next replica), which is why it is reported, not hidden.
	transport error
}

// writeBatchGroup collects writes for one OSD of one volume.
type writeBatchGroup struct {
	pp   *sdsnet.Pool
	done chan struct{} // closeBatchers: stop collecting

	intake chan *writeBatchSlot

	// work queues finished windows for the group's batchWorkers
	// persistent workers: pipeline depth batchWorkers (while one
	// round-trip drains, the collector forms the next window;
	// Pool.Get hands each dispatch its own connection, pool limit is
	// unlimited by default). A send blocks when all slots are busy:
	// the natural backpressure.
	work chan []*writeBatchSlot

	// slotFree recycles slots (reply channel included); winFree
	// recycles window slices; scratchFree the reqs/res arrays. They are
	// channels, not sync.Pools: a Pool caches per-P and is flushed at
	// every GC, so on a contended runner (workload goroutines migrate,
	// collectors are descheduled) Get misses its cache and New re-allocs
	// per operation. A capacity-bounded channel queue recycles across
	// goroutines reliably; the caps bound residency, and a full free
	// list just hands the object to the GC.
	slotFree    chan *writeBatchSlot
	winFree     chan []*writeBatchSlot
	scratchFree chan *writeBatchScratch
}

// writeBatchScratch is one dispatch's request/reply arrays. sent is a
// completion bitset (MaxBatchOps=64 → 8 bytes) for the any-order
// dispatch: the BatchEach callback marks a slot as it lands, and the
// post-failure sweep posts the transport error only to the slots that
// never got a reply.
type writeBatchScratch struct {
	reqs []sdsnet.BatchReq
	res  []sdsnet.BatchResult
	sent [8]byte
}

func (wg *writeBatchGroup) takeSlot() *writeBatchSlot {
	var s *writeBatchSlot
	select {
	case s = <-wg.slotFree:
	default:
		s = &writeBatchSlot{reply: make(chan writeBatchSlotResult, 1)}
	}
	s.oid, s.inObj = 0, 0
	s.payload, s.n = nil, 0
	s.hole, s.sparse = false, false
	s.abandoned.Store(false)
	select {
	case <-s.reply: // defensive: a posted reply nobody drained
	default:
	}
	return s
}

func (wg *writeBatchGroup) putSlot(s *writeBatchSlot) {
	s.payload = nil
	select {
	case wg.slotFree <- s:
	default: // free list full: let the GC take it
	}
}

func (wg *writeBatchGroup) takeWin() []*writeBatchSlot {
	select {
	case w := <-wg.winFree:
		return w[:0]
	default:
		return make([]*writeBatchSlot, 0, batchWindow)
	}
}

func (wg *writeBatchGroup) putWin(win []*writeBatchSlot) {
	for i := range win {
		win[i] = nil
	}
	select {
	case wg.winFree <- win[:0]:
	default: // free list full: let the GC take it
	}
}

func (wg *writeBatchGroup) takeScratch(n int) *writeBatchScratch {
	var sc *writeBatchScratch
	select {
	case sc = <-wg.scratchFree:
		if cap(sc.reqs) >= n {
			return sc
		}
	default:
	}
	// Cold list (or a window larger than anything seen): allocate the
	// arrays for this size; the next dispatch of the same shape takes
	// the recycled pair.
	return &writeBatchScratch{
		reqs: make([]sdsnet.BatchReq, n),
		res:  make([]sdsnet.BatchResult, n),
	}
}

func (wg *writeBatchGroup) putScratch(sc *writeBatchScratch) {
	select {
	case wg.scratchFree <- sc:
	default: // free list full: let the GC take it
	}
}

// post hands a slot its result. The reply value sitting in the
// buffered channel is the ownership token: the submitter recycles the
// slot when it takes the reply; a submitter that walked away (sets
// abandoned before leaving) cedes it, and post steals its own reply
// back and recycles. Exactly one party ever wins the receive, so the
// slot is put exactly once and the channel is empty on pool entry.
func (wg *writeBatchGroup) post(s *writeBatchSlot, r writeBatchSlotResult) {
	s.reply <- r
	if s.abandoned.Load() {
		select {
		case <-s.reply:
			wg.putSlot(s)
		default: // the submitter took the reply: it owns the slot
		}
	}
}

// writeBatchGroupFor returns (creating on demand) the collector for an
// OSD. Mirrors batchGroupFor for the read batcher.
func (v *Volume) writeBatchGroupFor(ref placement.Ref) (*writeBatchGroup, error) {
	v.batchMu.Lock()
	defer v.batchMu.Unlock()
	if v.batchClosed {
		return nil, ErrClosed
	}
	if v.writeBatchGroups == nil {
		v.writeBatchGroups = map[int32]*writeBatchGroup{}
	}
	wg, ok := v.writeBatchGroups[ref.OSD]
	if ok && wg.pp.Closed() {
		// Cluster.dropPool replaced this OSD's pool (restart/recovery):
		// the collector is retired (its dispatches get the closed-pool
		// error, which replicaWrite treats as a transport failure) and a
		// fresh one is built over the new pool.
		delete(v.writeBatchGroups, ref.OSD)
		close(wg.done)
		ok = false
	}
	if ok {
		return wg, nil
	}
	pp, err := v.cluster.pool(ref.OSD, ref.Addr)
	if err != nil {
		return nil, err
	}
	wg = &writeBatchGroup{
		pp:      pp,
		done:    make(chan struct{}),
		intake:  make(chan *writeBatchSlot, batchIntakeCap),
		work:    make(chan []*writeBatchSlot, batchWorkers),
		winFree: make(chan []*writeBatchSlot, batchWorkers),
		// Every in-flight slot is held by exactly one of: the intake
		// queue, a window (collector + batchWorkers work slots +
		// in-flight), transiently by a submitter, or a cancelled sender
		// awaiting service — this cap covers them all, so steady-state
		// puts never overflow.
		slotFree:    make(chan *writeBatchSlot, batchIntakeCap+(batchWorkers+2)*batchWindow+16),
		scratchFree: make(chan *writeBatchScratch, batchWorkers),
	}
	v.writeBatchGroups[ref.OSD] = wg
	v.batchWG.Add(1 + batchWorkers) // collector + persistent workers
	go v.runWriteBatchGroup(wg)
	for i := 0; i < batchWorkers; i++ {
		go v.writeBatchWorker(wg)
	}
	return wg, nil
}

// runWriteBatchGroup forms windows and issues one Pool.Batch per
// window. Mirrors runBatchGroup for the read batcher.
func (v *Volume) runWriteBatchGroup(wg *writeBatchGroup) {
	defer v.batchWG.Done()
	var win []*writeBatchSlot
	// One timer object for the collector's life: an isolated stream
	// (queue depth 1) publishes every arrival, so creating a fresh
	// timer per window would allocate one timer per operation.
	timer := time.NewTimer(batchWindowDelay)
	timer.Stop()
	fire := timer.C
	armed := false
	lastArrival := time.Now().Add(-2 * batchWindowDelay)
	for {
		select {
		case <-wg.done:
			// Release anyone queued so no sender parks forever; the
			// workers see the closed work queue and exit after their
			// current window.
			for {
				select {
				case s := <-wg.intake:
					wg.post(s, writeBatchSlotResult{transport: ErrClosed})
				default:
					close(wg.work)
					return
				}
			}
		case s := <-wg.intake:
			isolated := time.Since(lastArrival) > batchWindowDelay
			lastArrival = time.Now()
			win = append(win, s)
			if len(win) >= batchWindow {
				if armed {
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					armed = false
				}
				win = v.publishWrite(wg, win)
				continue
			}
			if !armed {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(batchWindowDelay)
				armed = true
			}
			// Opportunistic dispatch: an arrival that is isolated in
			// time (a quiet stream, e.g. queue-depth 1) has nothing to
			// coalesce with, so sending it now is pure latency saved —
			// the timer window only pays off when arrivals are dense.
			// len(intake)==0 keeps bursts together: the collector must
			// not cut a window while more slots are already queued.
			if isolated && len(wg.intake) == 0 && len(win) < batchWindow {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				armed = false
				win = v.publishWrite(wg, win)
				continue
			}
		case <-fire:
			armed = false
			win = v.publishWrite(wg, win)
		}
	}
}

// publishWrite hands a finished window to the workers (the bounded work
// queue IS the pipeline limit: a send blocks while all worker slots are
// busy, the intake queue absorbs arrivals meanwhile) and returns the
// recycled slice the collector fills next. Only the collector
// publishes, and only the collector closes wg.work, so the send can
// never race the close.
func (v *Volume) publishWrite(wg *writeBatchGroup, win []*writeBatchSlot) []*writeBatchSlot {
	if len(win) == 0 {
		return win
	}
	select {
	case wg.work <- win:
	case <-wg.done:
		for _, s := range win {
			wg.post(s, writeBatchSlotResult{transport: ErrClosed})
		}
		wg.putWin(win)
	}
	return wg.takeWin()
}

// writeBatchWorker runs windows off the work queue: persistent
// goroutines (one per group, batchWorkers per group), one Batch
// round-trip at a time each, so forming a window costs no goroutine.
func (v *Volume) writeBatchWorker(wg *writeBatchGroup) {
	defer v.batchWG.Done()
	// One deadline carrier per worker, re-armed per window: a pointer
	// converts to context.Context without boxing, so the write path
	// stays allocation-free (sdsnet.Conn only consults Deadline()).
	dl := &deadlineCtx{}
	for win := range wg.work {
		v.dispatchWrite(wg, win, dl)
	}
}

// writeBatchTimeout bounds one batched write round-trip. A window holds
// up to batchWindow chunk writes from many callers, so one stuck device
// write must not hold all of them for the transport's 30s opTimeout:
// past this bound the window fails as a transport error and
// replicaWrite applies its normal noteFailure + next-replica logic.
// The bound is far above a healthy window, which costs about one device
// latency now that the server runs a write run concurrently. A var so
// tests can shrink it.
var writeBatchTimeout = 2 * time.Second

// dispatchWrite issues the batch and reports per-slot status verbatim.
// Every slot leaves through wg.post, which routes the slot back to the
// pool exactly once (submitter-owned slots stay with the submitter).
//
// The exchange goes through Pool.BatchEach: the server answers in
// completion order (when it advertised capBatchAnyOrder), and the
// callback posts each slot the moment its own reply lands. That frees
// the slot's buffer for the next write without waiting for the slowest
// sub-op in the window — the head-of-line removal that a positional
// Batch cannot give. A slot is posted EXACTLY once: the callback
// covers the slots that got a reply, the post-failure sweep covers the
// rest.
func (v *Volume) dispatchWrite(wg *writeBatchGroup, win []*writeBatchSlot, dl *deadlineCtx) {
	sc := wg.takeScratch(len(win))
	reqs, res := sc.reqs[:len(win)], sc.res[:len(win)]
	defer wg.putScratch(sc)
	for i := range sc.sent {
		sc.sent[i] = 0
	}
	for i, s := range win {
		if s.hole {
			reqs[i] = sdsnet.BatchReq{
				Op:     sdsnet.OpWriteZeroes,
				OID:    s.oid,
				Offset: s.inObj,
				Len:    uint32(s.n),
			}
			if s.sparse {
				reqs[i].Flags = sdsnet.FlagsHole
			}
		} else {
			reqs[i] = sdsnet.BatchReq{
				Op:      sdsnet.OpWrite,
				OID:     s.oid,
				Offset:  s.inObj,
				Payload: s.payload,
			}
		}
	}
	writeBatchDispatches.Add(1)
	writeBatchSlots.Add(int64(len(win)))
	// The deadline spans the whole exchange: a window that timed out
	// fails over to the next replica.
	dl.d = time.Now().Add(writeBatchTimeout)
	err := wg.pp.BatchEach(dl, reqs, res, func(i int) {
		// The reply for sub-op i is in res[i]. For a write, the
		// payload has already been sent, so the slot can be handed
		// back to its submitter right now.
		sc.sent[i/8] |= 1 << (i % 8)
		wg.post(win[i], writeBatchSlotResult{status: res[i].Status})
	})
	if err != nil {
		// Whole round-trip failed (or the stream desynced mid-way):
		// every slot that never got a reply sees the transport error,
		// exactly as if its own Conn.Write had failed, and
		// replicaWrite applies its normal noteFailure + next-replica
		// logic.
		for i, s := range win {
			if sc.sent[i/8]&(1<<(i%8)) != 0 {
				continue // already posted by the callback
			}
			wg.post(s, writeBatchSlotResult{transport: err})
		}
		wg.putWin(win)
		return
	}
	// Defensive: the server sends exactly len(reqs) replies, so every
	// slot was posted by the callback. If any is still unsent the peer
	// is desyncing; report it rather than leaving the slot hanging.
	for i, s := range win {
		if sc.sent[i/8]&(1<<(i%8)) == 0 {
			wg.post(s, writeBatchSlotResult{transport: sdsnet.ErrProtocol})
		}
	}
	wg.putWin(win)
}

// batchWrite performs one batched write of p at oid/inObj against ref
// (or a WriteZeroes of n bytes when hole is set). handled=false means
// "batcher unavailable, use the single-op path" (disabled, legacy peer,
// volume closing); the caller then falls back to Pool.Write /
// Pool.WriteZeroes, so nothing is lost — including against a legacy
// peer, whose ErrBatchNotSupported preflight makes batchWrite report
// the error once and the NEXT chunk write go single-op (see the
// ErrBatchNotSupported case below). Otherwise it returns exactly what
// Pool.Write / Pool.WriteZeroes would have returned, so the caller's
// status switch needs no batch-specific cases.
func (v *Volume) batchWrite(ctx context.Context, ref placement.Ref, oid, inObj uint64, p []byte, n uint64, hole, sparse bool) (sdsnet.Status, error, bool) {
	if !batchEnabled {
		return 0, nil, false
	}
	if v.batchDisabled.Load() {
		return 0, nil, false
	}
	wg, gerr := v.writeBatchGroupFor(ref)
	if gerr != nil {
		return 0, nil, false
	}
	s := wg.takeSlot()
	s.oid, s.inObj = oid, inObj
	s.payload, s.n = p, n
	s.hole, s.sparse = hole, sparse
	select {
	case wg.intake <- s:
	case <-wg.done:
		wg.putSlot(s)
		return 0, nil, false
	case <-ctx.Done():
		wg.putSlot(s)
		return 0, ctx.Err(), true
	}
	select {
	case r := <-s.reply:
		// The reply was ours, so the slot is: recycling here is the
		// normal (non-abandoned) path and pairs with post's rule.
		wg.putSlot(s)
		if r.transport != nil {
			// A peer without negotiated batch support: stop batching
			// for this volume (the pool may hand out more such
			// connections) and let the caller fall back so THIS write
			// still succeeds via the single-op path.
			if r.transport == sdsnet.ErrBatchNotSupported {
				v.batchDisabled.Store(true)
				return 0, nil, false
			}
			return 0, r.transport, true
		}
		if r.status != sdsnet.StatusOK {
			op := sdsnet.OpWrite
			if hole {
				op = sdsnet.OpWriteZeroes
			}
			return r.status, &sdsnet.Error{Op: op, Status: r.status}, true
		}
		return sdsnet.StatusOK, nil, true
	case <-wg.done:
		// Closing (or cancelling) mid-flight: abandon the slot. Its
		// reply is a buffered channel, so the reply write cannot
		// block, and abandoned transfers recycling ownership to post.
		s.abandoned.Store(true)
		return 0, nil, false
	case <-ctx.Done():
		s.abandoned.Store(true)
		return 0, ctx.Err(), true
	}
}

//go:build linux

package vduse

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

// VDUSE ioctl numbers (uapi/linux/vduse.h), type = VDUSE_BASE = 0x81.
// Linux _IOC encoding: dir<<30 | size<<16 | type<<8 | nr, NONE=0 WRITE=1
// READ=2 (IOR=2, IOW=1, IOWR=3). Keep in sync with the kernel header.
const (
	iocGetAPIVersion  = 0x80088100 // _IOR(0x81, 0x00, u64)
	iocSetAPIVersion  = 0x40088101 // _IOW(0x81, 0x01, u64)
	iocCreateDev      = 0x41508102 // _IOW(0x81, 0x02, vduse_dev_config=336)
	iocDestroyDev     = 0x41008103 // _IOW(0x81, 0x03, char[256])
	iocIotlbGetFD     = 0xc0208110 // _IOWR(0x81, 0x10, vduse_iotlb_entry=32)
	iocDevGetFeatures = 0x80088111 // _IOR(0x81, 0x11, u64)
	iocVQSetup        = 0x40208114 // _IOW(0x81, 0x14, vduse_vq_config=32)
	iocVQGetInfo      = 0xc0308115 // _IOWR(0x81, 0x15, vduse_vq_info=48)
	iocVQSetupKickFD  = 0x40088116 // _IOW(0x81, 0x16, vduse_vq_eventfd=8)
	iocVQInjectIRQ    = 0x40048117 // _IOW(0x81, 0x17, u32)

	iocDevSetConfig       = 0x40088112 // _IOW(0x81, 0x12, vduse_config_data=8)
	iocDevInjectConfigIRQ = 0x00008113 // _IO(0x81, 0x13)
)

// Control message types (enum vduse_req_type) and results.
const (
	reqGetVQState     = 0
	reqSetStatus      = 1
	reqUpdateIOTLB    = 2
	reqSetVQGroupASID = 3
	reqSetVQReady     = 4
	reqSuspend        = 5

	reqResultOK     = 0
	reqResultFailed = 1

	efdCloexec = 0o2000000 // EFD_CLOEXEC (not in syscall package)

	// virtio device status bits (VDUSE_SET_STATUS payload).
	statusAcknowledge = 1
	statusDriver      = 2
	statusDriverOK    = 4
	statusFeaturesOK  = 8
	statusFailed      = 128

	devMsgSize = 152 // sizeof(vduse_dev_request) == sizeof(vduse_dev_response)
	devNameLen = 256
)

func ioctl(fd uintptr, req uintptr, arg unsafe.Pointer) (uintptr, error) {
	r, _, errno := syscall.Syscall(syscall.SYS_IOCTL, fd, req, uintptr(arg))
	if errno != 0 {
		return r, errno
	}
	return r, nil
}

// buildDevConfig serialises vduse_dev_config (336 bytes) followed by the
// configuration space (flexible array member).
func buildDevConfig(name string, nq uint16, features uint64, config []byte) []byte {
	cfg := make([]byte, 336+len(config))
	le := binary.LittleEndian
	copy(cfg, name) // name[256], NUL-padded
	le.PutUint32(cfg[256:], VendorID)
	le.PutUint32(cfg[260:], DevIDBlk)
	le.PutUint64(cfg[264:], features)
	le.PutUint32(cfg[272:], uint32(nq))          // vq_num
	le.PutUint32(cfg[276:], 4096)                // vq_align
	le.PutUint32(cfg[332:], uint32(len(config))) // config_size
	copy(cfg[336:], config)
	return cfg
}

// controlPath is the VDUSE control device the kernel module creates when
// it loads.
const controlPath = "/dev/vduse/control"

// openControl opens the VDUSE control device. A missing node means the
// vduse module is not loaded: the kernel autoloads it on the first open
// only when the module is available and udev/modalias is working, so the
// error names the fix (deploy/modules-load.d/unistord.conf makes the load
// automatic at boot).
func openControl() (*os.File, error) {
	cf, err := os.OpenFile(controlPath, os.O_RDWR, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("vduse: %s is missing: the vduse kernel module is not loaded - run `modprobe vduse` (and `modprobe virtio_vdpa vdpa` for the QEMU side), or install deploy/modules-load.d/unistord.conf to load it at boot: %w", controlPath, err)
		}
		return nil, fmt.Errorf("vduse: open control: %w", err)
	}
	return cf, nil
}

// CreateDevice creates a VDUSE device on /dev/vduse/control.
func CreateDevice(name string, nq uint16, features uint64, config []byte) error {
	cf, err := openControl()
	if err != nil {
		return err
	}
	defer cf.Close()
	var ver uint64
	if _, err := ioctl(cf.Fd(), iocGetAPIVersion, unsafe.Pointer(&ver)); err != nil {
		return fmt.Errorf("vduse: get api version: %w", err)
	}
	// Pin API v0: v1 (vq groups / address spaces) requires ngroups>=1
	// and nas>=1 in the create config and the *_V2 ioctls; v0 is
	// supported by every kernel that has VDUSE at all.
	var zero uint64
	if ver > 0 {
		if _, err := ioctl(cf.Fd(), iocSetAPIVersion, unsafe.Pointer(&zero)); err != nil {
			return fmt.Errorf("vduse: set api version 0 (kernel has %d): %w", ver, err)
		}
	}
	cfg := buildDevConfig(name, nq, features, config)
	if _, err := ioctl(cf.Fd(), iocCreateDev, unsafe.Pointer(&cfg[0])); err != nil {
		return fmt.Errorf("vduse: create dev %q: %w", name, err)
	}
	return nil
}

// setBounceSize writes the virtio-vdpa bounce buffer size (bytes) for a
// freshly created device. The kernel exposes it at
// /sys/class/vduse/<name>/bounce_size and resets it to the 64 MiB
// default on every (re)create, so it must be set after CreateDevice and
// before the driver attaches. A missing file (older kernel) is reported
// as an error by the caller, which treats it as non-fatal.
func setBounceSize(name string, size uint64) error {
	path := "/sys/class/vduse/" + name + "/bounce_size"
	if err := os.WriteFile(path, []byte(strconv.FormatUint(size, 10)), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

// DestroyDevice removes a VDUSE device by name.
func DestroyDevice(name string) error {
	cf, err := openControl()
	if err != nil {
		return err
	}
	defer cf.Close()
	var buf [devNameLen]byte
	copy(buf[:], name)
	if _, err := ioctl(cf.Fd(), iocDestroyDev, unsafe.Pointer(&buf[0])); err != nil && !errors.Is(err, syscall.ENOENT) {
		return fmt.Errorf("vduse: destroy dev %q: %w", name, err)
	}
	return nil
}

// queueState tracks one virtqueue: its ring (valid once the driver has
// enabled it), the kick eventfd, and the injected-IRQ counter.
type queueState struct {
	idx    uint32
	kickFD *os.File // eventfd readable by us, written by the kernel
	ring   *SplitRing
	irqs   uint64

	// drainMu serialises dispatchers of the ring: a kick, the
	// post-DRIVER_OK flush, and the watchdog can run at the same time.
	// Holding it means "no new work is being claimed"; it does NOT mean
	// the queue is idle — in-flight work lives in the worker pool and
	// is tracked by inflight (see quiesce).
	drainMu sync.Mutex

	// Parallel data path. The dispatcher (the goroutine holding
	// drainMu) claims avail entries serially (NextAvail is
	// single-consumer by construction), pins their guest buffers, and
	// hands ready-to-run jobs to the worker pool. Workers execute the
	// backend round-trips concurrently — that round-trip is ~50-100us
	// of loopback TCP, and doing it serially capped us at ~18K IOPS —
	// then complete (status + used + IRQ) and release their pins.
	jobs     chan *job
	inflight atomic.Int32 // claimed jobs not fully finished
	// ra is the per-queue read-ahead tracker (nil when disabled).
	// Workers of this queue share it; readAhead is internally locked.
	ra *readAhead
	// cond signals inflight == 0. The counter is atomic: completions
	// only touch ctrlMu/cond when the decrement REACHES zero (the
	// quiesce wake-up), not on every completion — under load 256
	// workers used to convoy on this mutex once per request.
	cond    *sync.Cond // guards the inflight==0 wake-up (guards ctrlMu)
	ctrlMu  sync.Mutex // guards cond/closed
	closed  bool       // Close: dispatcher must not enqueue
	workers sync.WaitGroup

	// irqPending coalesces interrupt requests: completions set it, and
	// it is flushed (one injectIRQ ioctl) when the queue goes idle
	// (last worker out in releaseJob) and at the end of each dispatch
	// cycle. Correctness: a completion sets the flag before it
	// decrements inflight, so the decrement that reaches zero sees
	// every completion of the burst; and any completion while the
	// dispatcher runs is flushed by the dispatcher's tail.
	irqPending atomic.Bool
	// irqBatch counts completions since the last interrupt so a batch
	// of finished requests is announced promptly even while the queue
	// stays saturated (inflight never reaches zero, so the idle flush in
	// releaseJob never fires under load).
	irqBatch atomic.Int32
}

// job is one validated virtio-blk request: chain parsed, header read,
// and every guest buffer it touches pinned (refs) so a concurrent
// IOTLB evict/refresh cannot pull the mappings out from under the
// worker (an unpinned Slice that lands on a munmapped page is SIGBUS).
type job struct {
	br   *BlkReq
	hdr  BlkReqHeader
	refs []*RegionRef
	ring *SplitRing // ring the request was claimed from (completion target)
	t0   time.Time  // dispatch time (debug timing only)
	// evict addrs is the dispatch-time copy of the data-segment
	// addresses: releaseJob drops all their mappings in one EvictAll
	// (one table mutation instead of one per segment).
	evictAddrs []uint64
	// mem serves this request's guest accesses through refs (see
	// pinnedMem); embedded so a job costs no extra allocation.
	mem pinnedMem
}

// pinnedMem is a job's view of guest memory: every access is served from
// the regions the dispatcher pinned for the request, falling back to the
// shared table only for an address no pin covers. Going through the table
// alone is not safe with several queues: another queue's completion
// (EvictAll) or a time-gated IOTLB refresh can unlink a region this
// request still uses — the pin keeps the pages mapped, but a table lookup
// no longer finds them, so the data copy failed (I/O error) or, worse,
// the status write failed and the completion was silently lost, leaving
// the guest's request outstanding forever.
type pinnedMem struct {
	refs []*RegionRef
	gm   SliceGuestMem
}

func (m *pinnedMem) Slice(iova uint64, length int) ([]byte, error) {
	for _, r := range m.refs {
		if b, ok := r.Slice(iova, uint64(length)); ok {
			return b, nil
		}
	}
	return m.gm.Slice(iova, length)
}

func (m *pinnedMem) Read(dst []byte, iova uint64) error {
	b, err := m.Slice(iova, len(dst))
	if err != nil {
		return err
	}
	copy(dst, b)
	return nil
}

func (m *pinnedMem) Write(src []byte, iova uint64) error {
	b, err := m.Slice(iova, len(src))
	if err != nil {
		return err
	}
	copy(b, src)
	return nil
}

func (m *pinnedMem) Acquire(iova uint64, length int) (*RegionRef, error) {
	return m.gm.Acquire(iova, length)
}

// queueWorkers is the per-queue worker pool size. A request spends
// nearly all of its time blocked in a backend round-trip (~2-3ms once
// the backend is saturated), so throughput is workers/RTT — 64 workers
// capped us at ~32K IOPS. Sizing the pool to the ring depth lets the
// queue keep the backend at its measured saturation point (176K IOPS
// at ~512 inflight). Workers are goroutines parked on a channel; those
// blocked on network I/O cost the scheduler nothing.
const queueWorkers = 256

// queueJobs bounds the dispatch window; a full channel throttles the
// dispatcher (and the ring naturally fills at num entries).
const queueJobs = vqMaxSize

// irqFlushBatch bounds how many completions may accumulate before an
// interrupt is injected. Under saturation the queue never goes idle, so
// without a threshold completions can sit in the used ring until the
// next guest kick (or the 250ms watchdog) notices them.
const irqFlushBatch = 16

func (q *queueState) startWorkers(d *Device) {
	q.jobs = make(chan *job, queueJobs)
	q.cond = sync.NewCond(&q.ctrlMu)
	for i := 0; i < queueWorkers; i++ {
		q.workers.Add(1)
		go func() {
			defer q.workers.Done()
			// Guest-memory faults (touching a DMA-unmapped region)
			// become recoverable panics on this goroutine; execJob's
			// recover turns them into I/O-error completions.
			debug.SetPanicOnFault(true)
			for j := range q.jobs {
				d.execJob(q, j)
			}
		}()
	}
}

// quiesce waits until no claimed work remains on the queue. Callers
// must hold q.drainMu (which excludes the dispatcher), so after
// quiesce returns the IOTLB/ring can be mutated with no worker
// touching guest memory. Queues whose workers never started (Serve
// not reached) have nothing in flight and return immediately.
func (d *Device) quiesce(q *queueState) {
	if q.cond == nil {
		return
	}
	q.cond.L.Lock()
	for q.inflight.Load() > 0 {
		q.cond.Wait()
	}
	q.cond.L.Unlock()
}

// releaseJob unpins the request's guest regions, drops the driver's
// per-request mappings (the driver DMA-unmaps them as soon as it sees
// our used entry), and reports completion to quiesce.
func (d *Device) releaseJob(q *queueState, j *job) {
	for _, p := range j.refs {
		p.Release()
	}
	j.refs = nil
	if len(j.evictAddrs) > 0 {
		d.iotlb.EvictAll(j.evictAddrs, evictMaxSize)
		j.evictAddrs = j.evictAddrs[:0]
	}
	if q.inflight.Add(-1) == 0 {
		// Last worker out. Broadcast under ctrlMu so a quiesce that
		// tested inflight>0 before our decrement cannot miss the
		// wake-up (it holds ctrlMu until it enters cond.Wait). Only
		// the transition to zero takes the lock: mid-burst
		// completions never touch ctrlMu at all.
		q.cond.L.Lock()
		q.cond.Broadcast()
		q.cond.L.Unlock()
		// The burst's completions are all in the used ring now, so
		// one interrupt covers them.
		d.flushIRQ(q)
	}
}

// execJob runs one job: backend I/O, status byte, used-ring entry. Any
// guest-memory fault (buffer DMA-unmapped under us: driver timeout
// racing our completion, reconnect leftovers) is turned into an
// I/O-error completion, which is exactly what unblocks the guest —
// virtio-blk has no blk-mq timeout, so an abandoned request would
// wedge everything.
func (d *Device) execJob(q *queueState, j *job) {
	completed := false
	complete := func(status uint8, written uint32) {
		if completed {
			return
		}
		completed = true
		if !d.completeSafe(q, j.ring, j.br, status, written, &j.mem) {
			d.warnf("q%d: head=%d: completion lost (status/used write failed): the guest request stays outstanding\n", q.idx, j.br.Head)
		}
	}
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "sdsd: vduse %s q%d: guest memory fault in worker (%v) head=%d — completing with I/O error\n",
				d.name, q.idx, r, j.br.Head)
			d.faultEvict(j.br.DataSegs) // rare path: per-seg evict is fine
			complete(StatusIOErr, 0)
		}
		d.releaseJob(q, j)
	}()
	status, written := d.execWith(q, j.br, j.hdr, &j.mem)
	if d.dbg && time.Since(j.t0) > 2*time.Millisecond {
		d.logf("q%d: head=%d exec-slow total-since-dispatch=%s\n", q.idx, j.br.Head, time.Since(j.t0))
	}
	complete(status, written)
}

// completeSafe writes the status byte and publishes the used entry.
// It runs under its own fault guard: it is called from recover
// handlers, where a second fault (status page itself unmapped) must
// degrade to "completion lost" (the watchdog/next kick picks it up)
// rather than crashing the daemon.
func (d *Device) completeSafe(q *queueState, ring *SplitRing, br *BlkReq, status uint8, written uint32, gm GuestMem) (ok bool) {
	prev := debug.SetPanicOnFault(true)
	defer func() {
		if recover() != nil {
			ok = false
		}
		debug.SetPanicOnFault(prev)
	}()
	if gm == nil {
		gm = d.gm
	}
	if err := br.WriteStatus(gm, status); err != nil {
		d.warnf("q%d: write status head=%d: %v\n", q.idx, br.Head, err)
		return false
	}
	if irq, err := ring.PushUsed(br.Head, written); err != nil {
		d.warnf("q%d: push used head=%d: %v\n", q.idx, br.Head, err)
		return false
	} else if irq {
		q.irqPending.Store(true)
		// Under load the queue never goes idle, so the idle flush in
		// releaseJob cannot be the only trigger: announce a finished
		// batch as soon as it is worth an interrupt.
		if q.irqBatch.Add(1) >= irqFlushBatch {
			d.flushIRQ(q)
		}
	}
	return true
}

// flushIRQ injects at most one pending interrupt for the queue.
func (d *Device) flushIRQ(q *queueState) {
	if q.irqPending.Swap(false) {
		q.irqBatch.Store(0)
		d.injectIRQ(q.idx)
	}
}

// faultEvict drops the per-request mappings covering the buffers we
// were touching, so the faulting IOVA is never used again; the driver
// re-maps (with a fresh IOVA) on the next submission. Large permanent
// mappings (QEMU-style whole-RAM) are kept, matching the pre-parallel
// drain guard's behaviour.
func (d *Device) faultEvict(segs []Seg) {
	for _, sg := range segs {
		d.iotlb.Evict(sg.Addr, evictMaxSize)
	}
}

// Device is a running VDUSE virtio-blk device backed by be.
type Device struct {
	name string
	be   Backend
	nq   uint16

	devFD *os.File // open on /dev/vduse/<name>: keeps the device attached
	iotlb *IOTLB
	gm    SliceGuestMem

	mu  sync.Mutex
	vqs []*queueState

	lastFull int64      // unix nanos of last full IOTLB pull (kick gate)
	attached bool       // reconnected to a pre-existing kernel device
	watchdog bool       // kick-loss watchdog armed (reconnect session only)
	pullMu   sync.Mutex // serialises VDUSE_IOTLB_GET_FD pulls
	trim     bool
	wz       bool
	ro       bool
	dbg      bool
	raOn     bool
	raOpt    ReadAheadOptions
	stop     chan struct{}
	irqWG    sync.WaitGroup // irqWatchdog (Serve) — waited for in Close
	lastWarn atomic.Int64   // warnf rate limit (unix nanos)
	done     chan struct{}
}

func (d *Device) logf(format string, args ...any) {
	if d.dbg {
		fmt.Fprintf(os.Stderr, "vduse[%s] %s "+format, append([]any{d.name, time.Now().Format("15:04:05.000")}, args...)...)
	}
}

// warnf reports a data-path anomaly that costs the guest a request (an
// I/O error or a lost completion) even without debug logging — these are
// what turn into a hung guest, so they must be visible — rate-limited to
// one line per second so a storm cannot flood the log.
func (d *Device) warnf(format string, args ...any) {
	now := time.Now().UnixNano()
	last := d.lastWarn.Load()
	if now-last < int64(time.Second) || !d.lastWarn.CompareAndSwap(last, now) {
		return
	}
	fmt.Fprintf(os.Stderr, "sdsd: vduse %s: "+format, append([]any{d.name}, args...)...)
}

// Options configures NewDevice.
type Options struct {
	// NumQueues is the number of virtqueues (default 1).
	NumQueues uint16
	// Trim / WriteZeroes advertise (and accept) REQ_DISCARD /
	// REQ_WRITE_ZEROES; disable when the backend cannot honour them.
	Trim        bool
	WriteZeroes bool
	// ReadOnly advertises VIRTIO_BLK_F_RO: the guest mounts the disk
	// read-only and every write request is refused with VIRTIO_BLK_S_IOERR
	// (the device is the read-only enforcement point, not the guest).
	ReadOnly bool
	// ReadAhead enables sequential read prefetch on the data path
	// (ideas §3.8): a proven sequential run of small reads widens the
	// first request of the run to a window fetch and serves the rest
	// of the run from cache. One window per queue, bounded by
	// ReadAheadWindow (default 256 KiB).
	ReadAhead bool
	// ReadAheadWindow bounds the prefetched window per queue in
	// bytes; 0 selects the default.
	ReadAheadWindow int
	// BounceSize sets the kernel's virtio-vdpa bounce buffer (in bytes)
	// for a freshly created device by writing /sys/class/vduse/<name>/
	// bounce_size. 0 leaves the kernel default (64 MiB) untouched.
	// Applied only to devices this session creates, not ones it
	// reattaches to (a live guest's buffer is already in use).
	BounceSize uint64
}

// NewDevice creates (or reattaches to) the kernel device and opens it,
// which attaches it to the vDPA bus; the VM can then bind it with
// `vdpa add ...`.
//
// Reconnect: VDUSE keeps a device alive while no daemon is connected
// (the kernel's ->release splices unanswered messages back for the next
// daemon). If /dev/vduse/<name> already exists we attach to it instead
// of creating: rebuild the queues from the kernel's VQ_GET_INFO, (re-)
// assign kick eventfds (the kernel replays kicks accumulated while we
// were gone), and pull the IOTLB. A device that another process holds
// open fails with EBUSY.
func NewDevice(name string, opts Options, be Backend) (*Device, error) {
	nq := opts.NumQueues
	if nq < 1 {
		nq = 1
	}
	_, statErr := os.Stat("/dev/vduse/" + name)
	attached := statErr == nil
	if attached && !vdpaBound(name) {
		// A device node with no vdpa device on top is the leftover of
		// a daemon that died (SIGKILL) after `vdpa dev del`: there is
		// no live guest to resume, and its geometry (queue count,
		// features, size) may differ from this session's options —
		// attaching to a 1-queue leftover with -vduse-queues 4 failed
		// vq setup, and a 4-queue leftover served with 1 queue would
		// hang the guest on the unserved queues after `vdpa dev add`.
		// Recreate it. Destroy refuses (EBUSY) while another process
		// holds the node open; then we keep attaching and the open
		// below reports the conflict.
		if DestroyDevice(name) == nil {
			attached = false
		}
	}
	if !attached {
		features := FeatureMask(opts.Trim, opts.WriteZeroes, opts.ReadOnly, nq > 1)
		if err := CreateDevice(name, nq, features, ConfigSpace(be.Size(), nq)); err != nil {
			return nil, err
		}
		// Set the bounce buffer before any driver attaches: the kernel
		// resets it to the 64 MiB default on (re)create, and a live
		// guest's buffer is already in use, so only a freshly created
		// device can be resized. A write failure is non-fatal — the
		// device still works at the kernel default.
		if opts.BounceSize > 0 {
			if err := setBounceSize(name, opts.BounceSize); err != nil {
				fmt.Fprintf(os.Stderr, "vduse: set bounce_size %d on %q: %v (continuing with kernel default)\n",
					opts.BounceSize, name, err)
			}
		}
	}
	df, err := os.OpenFile("/dev/vduse/"+name, os.O_RDWR, 0)
	if err != nil {
		if attached && errors.Is(err, syscall.EBUSY) {
			return nil, fmt.Errorf("vduse: dev %q exists and is open by another daemon", name)
		}
		return nil, fmt.Errorf("vduse: open dev: %w", err)
	}
	d := &Device{
		name:     name,
		be:       be,
		nq:       nq,
		devFD:    df,
		iotlb:    &IOTLB{},
		attached: attached,
		trim:     opts.Trim,
		wz:       opts.WriteZeroes,
		ro:       opts.ReadOnly,
		raOn:     opts.ReadAhead,
		raOpt:    ReadAheadOptions{WindowBytes: opts.ReadAheadWindow},
		dbg:      os.Getenv("SDS_VDUSE_DEBUG") != "",
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	d.gm = NewGuestMemWithPull(d.iotlb, d.pullOnMiss)
	if attached {
		// Reconnect to a live guest: the queue count is fixed by the
		// device the driver negotiated with; serving a different count
		// either fails vq setup or leaves queues unserved.
		if err := d.checkQueueCount(); err != nil {
			d.Close()
			return nil, err
		}
	}
	if err := d.setupVQs(); err != nil {
		d.Close()
		return nil, err
	}
	if attached {
		// The driver may already be (partly) initialised. Rebuild ring
		// state, kick fds and mappings so I/O resumes seamlessly.
		d.mu.Lock()
		for _, q := range d.vqs {
			if err := d.vqRefresh(q); err != nil {
				d.logf("attach vqRefresh q%d: %v\n", q.idx, err)
			}
		}
		d.mu.Unlock()
		d.pullMu.Lock()
		refreshErr := d.iotlbRefresh()
		d.pullMu.Unlock()
		if refreshErr != nil {
			d.logf("attach iotlb refresh: %v\n", refreshErr)
		}
	}
	return d, nil
}

// Attached reports whether this session reattached to a pre-existing
// kernel device (daemon reconnect) rather than creating a new one.
func (d *Device) Attached() bool { return d.attached }

// setupVQs allocates the kick eventfds and assigns them. The kernel
// requires all vqs set up (with max ring size) before a freshly created
// device can attach; on reconnect this re-assigns the fds and the
// kernel replays any kick accumulated while the fd was deassigned.
func (d *Device) setupVQs() error {
	vqs := make([]*queueState, 0, d.nq)
	// d.vqs only ever holds fully built queues: on an early return the
	// queues set up so far stay (Close deassigns and closes them), and no
	// nil entry is left for lockDrains/quiesce and friends to trip on.
	defer func() { d.vqs = vqs }()
	for i := 0; i < int(d.nq); i++ {
		var vc [32]byte
		binary.LittleEndian.PutUint32(vc[0:], uint32(i))
		binary.LittleEndian.PutUint16(vc[4:], vqMaxSize) // max ring size
		if _, err := ioctl(d.devFD.Fd(), iocVQSetup, unsafe.Pointer(&vc[0])); err != nil {
			return fmt.Errorf("vduse: vq setup %d: %w", i, err)
		}
		efd, _, errno := syscall.Syscall(syscall.SYS_EVENTFD2, 0, uintptr(efdCloexec), 0)
		if errno != 0 {
			return fmt.Errorf("vduse: eventfd: %w", errno)
		}
		kf := os.NewFile(uintptr(efd), "vduse-kick")
		var ea [8]byte
		binary.LittleEndian.PutUint32(ea[0:], uint32(i))
		binary.LittleEndian.PutUint32(ea[4:], uint32(int32(efd)))
		if _, err := ioctl(d.devFD.Fd(), iocVQSetupKickFD, unsafe.Pointer(&ea[0])); err != nil {
			kf.Close()
			return fmt.Errorf("vduse: kickfd %d: %w", i, err)
		}
		vqs = append(vqs, &queueState{idx: uint32(i), kickFD: kf, ra: newReadAhead(d.raOn, d.raOpt)})
	}
	return nil
}

// checkQueueCount verifies, on reconnect, that the kernel device has
// exactly d.nq virtqueues: VQ_GET_INFO succeeds for every index below the
// device's vq_num and fails (EINVAL) at and above it.
func (d *Device) checkQueueCount() error {
	has := func(idx uint32) bool {
		var info [48]byte
		binary.LittleEndian.PutUint32(info[0:], idx)
		_, err := ioctl(d.devFD.Fd(), iocVQGetInfo, unsafe.Pointer(&info[0]))
		return err == nil
	}
	if !has(uint32(d.nq)-1) || has(uint32(d.nq)) {
		n := uint32(0)
		for n < 256 && has(n) {
			n++
		}
		return fmt.Errorf("vduse: dev %q is live (bound to vdpa) with %d queue(s), but %d requested: run with -vduse-queues %d, or `vdpa dev del %s` first to recreate it", d.name, n, d.nq, n, d.name)
	}
	return nil
}

// vdpaBound reports whether a vdpa device sits on top of the VDUSE device
// name (`vdpa dev add name <name> mgmtdev vduse` names it identically),
// i.e. whether a guest-side driver may be live on it.
func vdpaBound(name string) bool {
	_, err := os.Stat("/sys/bus/vdpa/devices/" + name)
	return err == nil
}

// Serve runs the control-message loop and kick watchers until Close.
func (d *Device) Serve() {
	go d.msgLoop()
	for _, q := range d.vqs {
		q.startWorkers(d)
		go d.kickLoop(q)
	}
	d.irqWG.Add(1)
	go d.irqWatchdog()
	// On reconnect the driver is already live: requests it submitted
	// while no daemon was connected were timed out and their buffers
	// DMA-unmapped, so we must NOT replay them (touching freed guest
	// pages faults); refreshAndDrain fast-forwards past them. A fresh
	// session must serve what the driver queued at probe (whose
	// buffers are live, awaiting our completion).
	d.refreshAndDrain(!d.attached)
	close(d.done)
}

func (d *Device) Close() error {
	select {
	case <-d.stop:
	default:
		close(d.stop)
	}
	// The IRQ watchdog injects through devFD: it must be gone before the
	// fd is closed (a recycled fd number would get our ioctl).
	d.irqWG.Wait()
	if d.devFD != nil {
		// Stop producers: kickLoop exits when its eventfd closes;
		// q.closed refuses late enqueues. lockDrains then waits for
		// every dispatcher to leave dispatchLocked, quiesce drains the
		// worker pool (in-flight jobs release their pins and touch
		// guest memory), and only after workers.Stop may we close the
		// dev fd (completions inject IRQs through it) and unmap.
		// d.vqs is nil when Close runs after a failed setupVQs, and a
		// partially built queue has no kickFD yet.
		for _, q := range d.vqs {
			if q == nil {
				continue
			}
			var ea [8]byte
			binary.LittleEndian.PutUint32(ea[0:], q.idx)
			binary.LittleEndian.PutUint32(ea[4:], 0xFFFFFFFF) // VDUSE_EVENTFD_DEASSIGN
			ioctl(d.devFD.Fd(), iocVQSetupKickFD, unsafe.Pointer(&ea[0]))
			q.kickFD.Close()
			if q.jobs != nil {
				q.ctrlMu.Lock()
				q.closed = true
				q.ctrlMu.Unlock()
			}
		}
		d.lockDrains()
		for _, q := range d.vqs {
			if q == nil || q.jobs == nil {
				continue
			}
			d.quiesce(q)
			close(q.jobs)
			q.workers.Wait()
		}
		d.unlockDrains()
		d.devFD.Close()
	}
	d.iotlb.ReleaseAll()
	// Deliberately NOT destroyed: the kernel keeps a VDUSE device alive
	// while no daemon is connected, so a restarted daemon reattaches and
	// I/O resumes (kicks accumulated while we were gone are replayed).
	// Callers that mean to remove the volume call Destroy.
	return nil
}

// Destroy destroys the kernel device (the device disappears from
// /dev/vduse and the vDPA bus). Close deliberately keeps the device
// alive so a restarted daemon can reattach; callers that really mean
// to remove the volume call Destroy.
func (d *Device) Destroy() error {
	return DestroyDevice(d.name)
}

// ------------------------------------------------------------------
// Control messages
// ------------------------------------------------------------------

// msg offsets in vduse_dev_request: type@0 request_id@4 reserved@8;
// union@24: vq_state{index@24, avail_idx@32}, status{u8@24},
// iova{start@24, last@32}.
func (d *Device) msgLoop() {
	buf := make([]byte, devMsgSize)
	for {
		if _, err := io.ReadFull(d.devFD, buf); err != nil {
			return // device closed
		}
		typ := binary.LittleEndian.Uint32(buf[0:])
		id := binary.LittleEndian.Uint32(buf[4:])
		d.logf("req type=%d id=%d payload=% x\n", typ, id, buf[24:56])
		var resp [devMsgSize]byte
		binary.LittleEndian.PutUint32(resp[0:], id)
		resp[4] = reqResultOK
		switch typ {
		case reqGetVQState:
			idx := binary.LittleEndian.Uint32(buf[24:])
			binary.LittleEndian.PutUint32(resp[24:], idx)
			d.mu.Lock()
			if int(idx) < len(d.vqs) && d.vqs[idx].ring != nil {
				avail, _ := d.vqs[idx].ring.State()
				// struct vduse_vq_state: index u32, then the split
				// union immediately: avail_index u16 at +4.
				binary.LittleEndian.PutUint16(resp[28:], avail)
			}
			d.mu.Unlock()
		case reqSetStatus:
			st := buf[24]
			if st == 0 {
				// Driver reset: rings are invalid from now on.
				d.mu.Lock()
				for _, q := range d.vqs {
					q.ring = nil
				}
				d.mu.Unlock()
			} else if st&statusDriverOK != 0 {
				// The kernel clears vq->kickfd on device reset
				// (virtio_dev_probe resets before driving the
				// device), so (re)assign our kick eventfds now;
				// the kernel replays any kick accumulated while
				// the fd was gone. This mirrors libvduse, which
				// sets kick fds at vhost dev start.
				for _, q := range d.vqs {
					var ea [8]byte
					binary.LittleEndian.PutUint32(ea[0:], q.idx)
					binary.LittleEndian.PutUint32(ea[4:], uint32(int32(q.kickFD.Fd())))
					if _, err := ioctl(d.devFD.Fd(), iocVQSetupKickFD, unsafe.Pointer(&ea[0])); err != nil {
						d.logf("kickfd reassign q%d: %v\n", q.idx, err)
						resp[4] = reqResultFailed
					}
				}
				// Fetch ring addresses, pull the IOTLB (the
				// virtio-vDPA driver maps through the DMA API
				// and sends no IOTLB messages), and drain
				// whatever sits in the avail ring: the driver
				// may have submitted requests before the queue
				// was ready (virtio-blk probe does) and the
				// kernel drops those kicks.
				d.refreshAndDrain(true)
			}
		case reqUpdateIOTLB:
			start := binary.LittleEndian.Uint64(buf[24:])
			last := binary.LittleEndian.Uint64(buf[32:])
			if err := d.iotlbApply(start, last); err != nil {
				resp[4] = reqResultFailed
			}
		case reqSetVQReady:
			// vduse_vq_ready: num u32@24, ready u8@28. The kernel
			// marks the vq ready right after our reply and
			// replays any kick accumulated while it was not;
			// the ring must be live before that happens.
			idx := binary.LittleEndian.Uint32(buf[24:])
			ready := buf[28] != 0
			d.logf("set vq ready: idx=%d ready=%v\n", idx, ready)
			d.mu.Lock()
			if int(idx) < len(d.vqs) {
				if err := d.vqRefresh(d.vqs[idx]); err != nil {
					d.logf("vqRefresh q%d at SET_VQ_READY: %v\n", idx, err)
					resp[4] = reqResultFailed
				}
			}
			d.mu.Unlock()
		case reqSuspend, reqSetVQGroupASID:
			// API v0 does not negotiate these; acknowledge.
		default:
			resp[4] = reqResultFailed
		}
		if _, err := d.devFD.Write(resp[:]); err != nil {
			return
		}
	}
}

// iotlbPullRange pulls kernel IOTLB regions overlapping [start,last]
// (the VDUSE_IOTLB_GET_FD loop). Used on mapping misses: the virtio-vDPA
// driver maps request buffers through the DMA API without any message,
// so a lookup miss is the signal that a new mapping appeared.
// Caller must NOT hold d.mu (Lookup's RLock is taken inside).
func (d *Device) iotlbPullRange(start, last uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for start <= last {
		var e [32]byte
		binary.LittleEndian.PutUint64(e[8:], start)
		binary.LittleEndian.PutUint64(e[16:], last)
		regFD, err := ioctl(d.devFD.Fd(), iocIotlbGetFD, unsafe.Pointer(&e[0]))
		// The kernel answers -EINVAL when no map overlaps the range
		// (uapi/linux/vduse.h: "Return -EINVAL means the IOVA region
		// doesn't exist"); -ENOENT is kept for other kernels.
		if errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.EINVAL) {
			return ErrNotMapped // kernel has nothing covering the range
		}
		if err != nil {
			return fmt.Errorf("vduse: iotlb get fd [%x,%x]: %w", start, last, err)
		}
		moff := binary.LittleEndian.Uint64(e[0:])
		mstart := binary.LittleEndian.Uint64(e[8:])
		mlast := binary.LittleEndian.Uint64(e[16:])
		if old, ok := d.iotlb.Exact(mstart, mlast); ok {
			syscall.Close(int(regFD))
			_ = old
			// Range already mapped; the fd's pages are the same.
			// Keep the existing mapping and stop: a single pull
			// covers contiguous requests.
			break
		}
		base, err := syscall.Mmap(int(regFD), int64(moff), int(mlast-mstart+1),
			syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		syscall.Close(int(regFD))
		if err != nil {
			return fmt.Errorf("vduse: mmap iotlb [%x,%x]: %w", mstart, mlast, err)
		}
		d.iotlb.Add(Region{Start: mstart, Last: mlast, Mem: base})
		if mlast >= last {
			break
		}
		start = mlast + 1
	}
	return nil
}

// pullOnMiss is the iovaMem pull hook: fetch the kernel mapping for a
// range the local table just missed.
func (d *Device) pullOnMiss(iova, length uint64) error {
	if length == 0 || iova+length-1 < iova {
		return ErrNotMapped
	}
	return d.iotlbPullRange(iova, iova+length-1)
}

// iotlbRefresh re-pulls the kernel's IOTLB and reconciles our mappings.
//
// The kernel NEVER pushes VDUSE_UPDATE_IOTLB in the virtio-vDPA path:
// the driver publishes rings and maps request buffers through the DMA
// API (vduse_dev_map_page), which records IOVA ranges in the kernel
// domain without sending any message. A libvduse-style daemon must pull
// the table with VDUSE_IOTLB_GET_FD (the whole pull below the requested
// start, capped at last; -ENOENT means "no more regions" and ends the
// loop). We re-pull the full range and keep every mapping whose range
// is unchanged, so steady-state calls cost a couple of ioctls and no
// remapping. The caller must hold d.mu.
func (d *Device) iotlbRefresh() error {
	type held struct {
		regFD uintptr
		e     [32]byte
	}
	fresh := map[uint64]Region{} // unchanged regions, by Start
	want := map[uint64]held{}    // changed regions, fd open
	var start uint64
	const last = ^uint64(0)
	for {
		var e [32]byte
		binary.LittleEndian.PutUint64(e[8:], start)
		binary.LittleEndian.PutUint64(e[16:], last)
		regFD, err := ioctl(d.devFD.Fd(), iocIotlbGetFD, unsafe.Pointer(&e[0]))
		// -EINVAL (this kernel) / -ENOENT (older): no map overlaps
		// [start, last] — the pull walked off the end of the table.
		if errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.EINVAL) {
			break // end of table
		}
		if err != nil {
			for _, h := range want {
				syscall.Close(int(h.regFD))
			}
			return fmt.Errorf("vduse: iotlb get fd [%x,%x]: %w", start, last, err)
		}
		mstart := binary.LittleEndian.Uint64(e[8:])
		mlast := binary.LittleEndian.Uint64(e[16:])
		if old, ok := d.iotlb.Exact(mstart, mlast); ok {
			fresh[mstart] = old
		} else {
			want[mstart] = held{regFD: regFD, e: e}
		}
		if mlast >= last {
			break
		}
		start = mlast + 1
	}

	dropCount := 0
	for _, r := range d.iotlb.Snapshot() {
		if _, ok := fresh[r.Start]; !ok {
			dropCount++
		}
	}
	d.iotlb.Replace(fresh)
	// Old and new range are identical, so swapping under the IOTLB lock
	// leaves no lookup gap; add mappings before unmapping the old ones.
	for _, h := range want {
		moff := binary.LittleEndian.Uint64(h.e[0:])
		mstart := binary.LittleEndian.Uint64(h.e[8:])
		mlast := binary.LittleEndian.Uint64(h.e[16:])
		base, err := syscall.Mmap(int(h.regFD), int64(moff), int(mlast-mstart+1),
			syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		syscall.Close(int(h.regFD))
		if err != nil {
			return fmt.Errorf("vduse: mmap iotlb [%x,%x]: %w", mstart, mlast, err)
		}
		// Regions starting at mstart are already accounted for in
		// fresh/drop; Add only trims foreign overlaps. The table
		// owns removed mappings and unmaps them (pinned ones are
		// parked until their last release).
		d.iotlb.Add(Region{Start: mstart, Last: mlast, Mem: base})
	}
	if len(want) > 0 || dropCount > 0 {
		d.logf("iotlb: %d regions (+%d -%d)\n", len(fresh)+len(want), len(want), dropCount)
	}
	return nil
}

// lockDrains/unlockDrains serialise an IOTLB refresh against every
// queue's drain: refresh munmaps regions the kernel dropped, and a
// concurrent drain may hold slices into exactly those regions (the
// DRIVER_OK refresh in msgLoop races the kickLoop drain; on reconnect
// both can run at once). Lock ordering is always drainMu-then-pullMu.
func (d *Device) lockDrains() {
	for _, q := range d.vqs {
		q.drainMu.Lock()
	}
}

func (d *Device) unlockDrains() {
	for i := len(d.vqs) - 1; i >= 0; i-- {
		d.vqs[i].drainMu.Unlock()
	}
}

// refreshLocked re-pulls the IOTLB with all queue work frozen. Caller
// must not hold any drainMu.
func (d *Device) refreshLocked() {
	d.lockDrains()
	for _, q := range d.vqs {
		if q.jobs != nil {
			d.quiesce(q)
		}
	}
	d.pullMu.Lock()
	err := d.iotlbRefresh()
	d.pullMu.Unlock()
	d.unlockDrains()
	if err != nil {
		d.logf("iotlb refresh: %v\n", err)
	}
}

// refreshAndDrain re-reads ring addresses and IOTLB mappings from the
// kernel. Called at DRIVER_OK, on attach (reconnect), and at startup.
//
// The avail-ring contents matter in both cases. The driver leaves its
// own DMA buffers mapped until it sees a used entry for them, so
// entries submitted before (or while) the daemon was gone are safe to
// read and MUST be completed: virtio-blk waits on in-flight requests
// forever (there is no blk-mq timeout for it), and an abandoned
// request keeps its page locked — that deadlock blocks every open of
// the block device, device removal, everything.
//
// On reconnect (drain=false) we align our used-ring cursor with the
// driver's used.idx (the pre-crash daemon's completions the driver
// already consumed) and drain the pending avail entries. Requests
// whose buffers were genuinely unmapped fault on read; drainLocked's
// guard completes those with I/O error, which is exactly the semantics
// the guest needs to unblock.
func (d *Device) refreshAndDrain(drain bool) {
	d.mu.Lock()
	for _, q := range d.vqs {
		if err := d.vqRefresh(q); err != nil {
			d.logf("vqRefresh q%d: %v\n", q.idx, err)
		}
	}
	d.mu.Unlock()
	d.refreshLocked()
	if !drain {
		// Reconnect. The entries the device owes the driver are
		// exactly avail[used.idx .. avail.idx-1]: the driver adds
		// one avail slot per submission and releases DMA only when
		// it consumes the matching used slot, so everything from
		// its used.idx up to avail.idx is in flight and must be
		// completed (virtio-blk has no blk-mq timeout). The
		// kernel's stored avail_index is always 0 on the VDUSE
		// path — it is a fresh-device initial value, not a
		// reconnect source of truth. Drain from used.idx, push
		// used from used.idx too.
		for _, q := range d.vqs {
			d.mu.Lock()
			ring := q.ring
			d.mu.Unlock()
			if ring == nil {
				continue
			}
			kAvail, _ := ring.State() // fresh-device cursor (0)
			start, end := kAvail, kAvail
			if av, okA := d.readAvailIdx(q, ring); okA {
				end = av
				if us, okU := d.readUsedIdx(q, ring); okU {
					start = us
				} else {
					start = end // nothing known outstanding
				}
			}
			ring.SetState(start, start)
			d.logf("attach q%d: replaying avail[%d..%d) (used from %d)\n",
				q.idx, start, end, start)
		}
	}
	d.lockDrains()
	for _, q := range d.vqs {
		d.mu.Lock()
		ring := q.ring
		d.mu.Unlock()
		if ring != nil {
			d.dispatchLocked(q, ring)
			d.flushIRQ(q)
		}
	}
	d.unlockDrains()
	if !drain {
		// Reconnect: the kick we may have missed is the one the driver
		// rang between the old daemon's death and our kickfd assignment
		// (kicks are replayed by the kernel, but a kick that arrived
		// while no fd existed and before `kicked` was consulted can be
		// lost). Poll the avail ring for a while so the guest's pending
		// request is served even if its kick never reaches us.
		go d.watchdogDrain()
	}
}

// watchdogDrain polls every queue's avail ring for a few seconds after a
// reconnect and drains anything that shows up late; it stops as soon as a
// real kick arrives (kickLoop sets q.kicked).
func (d *Device) watchdogDrain() {
	deadline := time.Now().Add(30 * time.Second)
	type snap struct {
		a, u uint16
		err  string
	}
	prev := map[uint32]snap{}
	for time.Now().Before(deadline) {
		select {
		case <-d.stop:
			return
		case <-time.After(250 * time.Millisecond):
		}
		// Wake the driver for completions the previous session pushed
		// to the used ring whose interrupt never landed (the IRQ was
		// injected while no fd/callback was assigned). A spurious
		// interrupt is harmless: vring_interrupt finds nothing new.
		for _, q := range d.vqs {
			d.injectIRQ(q.idx)
		}
		// lockDrains holds every q.drainMu, so the ring is ours
		// exclusively (a concurrent kick drains after we release).
		d.lockDrains()
		for _, q := range d.vqs {
			d.mu.Lock()
			ring := q.ring
			d.mu.Unlock()
			if ring == nil {
				continue
			}
			pending, err := ring.HasPending()
			la, lu := ring.State()
			ai, aierr := ring.AvailIdx()
			ui, uier := ring.UsedIdx()
			// Log only on state change to keep the reconnect trace
			// readable (the watchdog fires 4x/second otherwise).
			cur := snap{ai, ui, fmt.Sprint(aierr, uier)}
			if d.dbg && cur != prev[q.idx] {
				prev[q.idx] = cur
				d.logf("watchdog q%d: pending=%v err=%v last=(%d,%d) live=(%d,%d) liveerr=(%v,%v)\n",
					q.idx, pending, err, la, lu, ai, ui, aierr, uier)
			}
			if err == nil && pending {
				d.dispatchLocked(q, ring)
			}
		}
		d.unlockDrains()
	}
}

// readUsedIdx / readAvailIdx read the guest ring indices for cursor
// alignment on reconnect. Ring pages may have been unmapped when the
// previous daemon died, so the reads run under the same SIGBUS guard as
// drains; ok=false means the page is dead — the caller keeps the
// fresh-device cursor and the drain's own guard handles the rest.
func (d *Device) readUsedIdx(q *queueState, ring *SplitRing) (used uint16, ok bool) {
	return d.readIdx(q, "used", ring.UsedIdx)
}

func (d *Device) readAvailIdx(q *queueState, ring *SplitRing) (avail uint16, ok bool) {
	return d.readIdx(q, "avail", ring.AvailIdx)
}

func (d *Device) readIdx(q *queueState, what string, fn func() (uint16, error)) (v uint16, ok bool) {
	prev := debug.SetPanicOnFault(true)
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "sdsd: vduse %s q%d: %s idx read fault (%v) — ring pages dead\n",
				d.name, q.idx, what, r)
			v, ok = 0, false
		}
		debug.SetPanicOnFault(prev)
	}()
	x, err := fn()
	if err != nil {
		d.logf("attach q%d %s idx read: %v\n", q.idx, what, err)
		return 0, false
	}
	return x, true
}

// iotlbApply (re)maps every IOVA region overlapping [start,last]; the
// loop shape mirrors QEMU libvduse. Old overlapping regions are removed
// and unmapped.
func (d *Device) iotlbApply(start, last uint64) error {
	d.iotlb.RemoveRange(start, last)
	for start <= last {
		var e [32]byte
		binary.LittleEndian.PutUint64(e[8:], start)
		binary.LittleEndian.PutUint64(e[16:], last)
		// IOTLB_GET_FD returns a fresh fd on the region; the entry is
		// updated with {offset, start, last, perm}.
		regFD, err := ioctl(d.devFD.Fd(), iocIotlbGetFD, unsafe.Pointer(&e[0]))
		if err != nil {
			if errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.EINVAL) {
				break // no map overlaps [start,last]: done
			}
			return fmt.Errorf("vduse: iotlb get fd [%x,%x]: %w", start, last, err)
		}
		moff := binary.LittleEndian.Uint64(e[0:])
		mstart := binary.LittleEndian.Uint64(e[8:])
		mlast := binary.LittleEndian.Uint64(e[16:])
		size := int(mlast - mstart + 1)
		base, err := syscall.Mmap(int(regFD), int64(moff), size,
			syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		syscall.Close(int(regFD))
		if err != nil {
			return fmt.Errorf("vduse: mmap iotlb [%x,%x]: %w", mstart, mlast, err)
		}
		d.iotlb.Add(Region{Start: mstart, Last: mlast, Mem: base})
		if mlast >= last {
			break
		}
		start = mlast + 1
	}
	return nil
}

// vqRefresh (re)reads a virtqueue's ring addresses from the kernel
// (vduse_vq_info 48B: index@0 num@4 desc@8 avail@16 used@24
// split.avail_index@32 ready@40) and (re)builds its SplitRing.
// The caller must hold d.mu.
func (d *Device) vqRefresh(q *queueState) error {
	var info [48]byte
	binary.LittleEndian.PutUint32(info[0:], q.idx)
	if _, err := ioctl(d.devFD.Fd(), iocVQGetInfo, unsafe.Pointer(&info[0])); err != nil {
		return fmt.Errorf("vduse: vq get info %d: %w", q.idx, err)
	}
	num := binary.LittleEndian.Uint16(info[4:])
	desc := binary.LittleEndian.Uint64(info[8:])
	avail := binary.LittleEndian.Uint64(info[16:])
	used := binary.LittleEndian.Uint64(info[24:])
	// inline union@32: vduse_vq_state_split{avail_index u16} at 32; ready@40.
	availIdx := binary.LittleEndian.Uint16(info[32:])
	ready := info[40] != 0
	d.logf("vq%d info: num=%d desc=%x avail=%x used=%x availIdx=%d ready=%v\n",
		q.idx, num, desc, avail, used, availIdx, ready)
	if !ready {
		q.ring = nil
		return nil
	}
	ring := NewSplitRing(d.gm, num, desc, avail, used)
	ring.SetState(availIdx, availIdx) // used idx is not tracked by kernel: fresh device
	q.ring = ring
	return nil
}

// ------------------------------------------------------------------
// I/O path
// ------------------------------------------------------------------

// kickLoop drains queue q whenever the kernel signals its kick eventfd.
//
// Each kick also (time-gated) re-pulls the IOTLB: the virtio-vDPA driver
// DMA-maps every request's buffers with a fresh IOVA and sends us no
// message, so a kick is the only cheap signal that new mappings exist.
// The gate keeps the syscall cost off the hot path — a lookup miss
// (pullOnMiss) covers the common case of a brand-new IOVA, the refresh
// cleans up regions the driver unmapped.
func (d *Device) kickLoop(q *queueState) {
	b := make([]byte, 8)
	for {
		if _, err := q.kickFD.Read(b); err != nil {
			return
		}
		d.mu.Lock()
		ring := q.ring
		if ring == nil {
			// Kick raced queue enable: try to pick the ring up now.
			if err := d.vqRefresh(q); err == nil {
				ring = q.ring
			}
		}
		now := time.Now().UnixNano()
		stale := now-d.lastFull >= int64(kickRefreshInterval)
		if stale {
			d.lastFull = now
		}
		d.mu.Unlock()
		d.logf("kick q%d ring=%v\n", q.idx, ring != nil)
		if ring == nil {
			continue
		}
		q.drainMu.Lock()
		if stale {
			// Hold drainMu (no new claims while the table is
			// rebuilt) but do NOT quiesce: in-flight jobs keep their
			// regions pinned, and IOTLB.Replace parks pinned regions
			// as zombies that are munmapped only by the last Release,
			// so the refresh cannot yank mappings out from under
			// served requests. Waiting for inflight==0 here turned
			// this time-gated refresh (every kickRefreshInterval)
			// into a drain-to-zero barrier: one slow backend read
			// (an O_DIRECT device read, a stuck replica) froze the
			// whole queue — no new requests claimed — for its full
			// latency. Control-path refreshes (refreshLocked) and
			// Close still quiesce.
			d.pullMu.Lock()
			if err := d.iotlbRefresh(); err != nil {
				d.logf("iotlb refresh: %v\n", err)
			}
			d.pullMu.Unlock()
		}
		d.dispatchLocked(q, ring)
		q.drainMu.Unlock()
		// One interrupt per kick cycle: workers that completed during
		// dispatch left irqPending set; stragglers completing later
		// flush at the idle transition in releaseJob.
		d.flushIRQ(q)
	}
}

// kickRefreshInterval is the minimum spacing between full IOTLB pulls
// triggered by kicks.
const kickRefreshInterval = 5 * time.Millisecond

// evictMaxSize bounds the IOTLB regions we drop after completing a
// request. The virtio-vDPA driver maps request buffers page-by-page, so
// those regions are small; a QEMU-style mapping of all guest RAM is
// huge, permanent, and must not be torn down per request.
const evictMaxSize = 8 << 20

// dispatchLocked is the queue dispatcher: it claims avail entries
// serially (NextAvail is single-consumer), parses and validates each
// chain, pins every guest buffer the request touches, and hands the
// job to the worker pool. All guest-memory reads it performs (chain,
// header) happen here, inline, under the dispatcher's fault guard: a
// fault on these pages means the ring/buffer pages are gone, which
// keeps the original queue-kill semantics (a broken guest is not worth
// an infinite error loop).
//
// Caller must hold q.drainMu (serialises dispatchers) and q.ring must
// be the queue's current ring.
func (d *Device) dispatchLocked(q *queueState, ring *SplitRing) {
	prev := debug.SetPanicOnFault(true)
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "sdsd: vduse %s q%d: guest memory fault in dispatcher (%v) — mappings for claimed entries are gone\n",
				d.name, q.idx, r)
		}
		debug.SetPanicOnFault(prev)
	}()
	gm := d.gm
	for {
		head, err := ring.NextAvail()
		if err != nil || head < 0 {
			return
		}
		segs, err := ReadChain(gm, ring.DescBase(), int(ring.Size()), uint16(head))
		var br *BlkReq
		var hdr BlkReqHeader
		if err == nil {
			br, err = ParseBlkChain(segs, uint16(head))
			if err == nil {
				hdr, err = br.ReadHeader(gm)
			}
		}
		if err != nil {
			// Malformed chain: log once and stop the queue; a broken
			// guest is not worth an infinite error loop. With debug on,
			// dump the raw head descriptor and the chain so the
			// offending segment is visible.
			if d.dbg {
				var raw [16]byte
				if rerr := d.gm.Read(raw[:], ring.DescBase()+uint64(head)*16); rerr == nil {
					d.logf("q%d: head=%d desc=%x\n", q.idx, head, raw[:])
				} else {
					d.logf("q%d: head=%d desc read: %v\n", q.idx, head, rerr)
				}
				ai, aerr := ring.AvailIdx()
				ui, uerr := ring.UsedIdx()
				d.logf("q%d: availIdx=%d (lastAvail=%d, err=%v) usedIdx=%d (err=%v) segs:",
					q.idx, ai, ring.lastAvail-1, aerr, ui, uerr)
				for i, sg := range segs {
					d.logf(" [%d %x len=%d w=%v]", i, sg.Addr, sg.Len, sg.Write)
				}
				d.logf("\n")
			}
			fmt.Fprintf(os.Stderr, "sdsd: vduse %s q%d: %v\n", d.name, q.idx, err)
			return
		}
		// Pin every buffer the worker will touch (header copy is done;
		// data segments and status byte are touched in the worker).
		// Pinning a segment whose mapping vanished under us is fatal to
		// this request only: complete it with I/O error and keep going.
		nsegs := len(br.DataSegs) + 1
		refs := make([]*RegionRef, 0, nsegs)
		pinStart := time.Now()
		pulls := 0
		pin := func(addr uint64, length int) bool {
			p, perr := gm.Acquire(addr, length)
			if perr != nil {
				if d.dbg {
					d.logf("q%d: pin(%x,%d): %v\n", q.idx, addr, length, perr)
				}
				return false
			}
			refs = append(refs, p)
			return true
		}
		ok := true
		for _, sg := range br.DataSegs {
			if !pin(sg.Addr, int(sg.Len)) {
				ok = false
				break
			}
		}
		if ok && !pin(br.StatusSeg.Addr, 1) {
			ok = false
		}
		if d.dbg && ok {
			_ = pulls
			d.logf("q%d: head=%d segs=%d pin=%s\n", q.idx, head, nsegs, time.Since(pinStart))
		}
		if !ok {
			for _, p := range refs {
				p.Release()
			}
			// Data-seg mappings are already partly gone: drop what we
			// can so the faulting IOVAs are not reused.
			d.faultEvict(br.DataSegs)
			d.warnf("q%d: head=%d: pinning a guest buffer failed: completing with I/O error\n", q.idx, head)
			if !d.completeSafe(q, ring, br, StatusIOErr, 0, nil) {
				d.warnf("q%d: head=%d: pin failed and completion lost\n", q.idx, head)
			}
			continue
		}
		j := &job{br: br, hdr: hdr, refs: refs, ring: ring, t0: pinStart}
		// Snapshot the data-segment addresses now: releaseJob drops all
		// their mappings with a single EvictAll (one table mutation per
		// request instead of one per segment).
		if len(br.DataSegs) > 0 {
			j.evictAddrs = make([]uint64, len(br.DataSegs))
			for i, sg := range br.DataSegs {
				j.evictAddrs[i] = sg.Addr
			}
		}
		// inflight accounting must be incremented before the job is
		// visible to workers (releaseJob decrements): publish under
		// ctrlMu so a concurrent Close (which sets closed, then drains)
		// can never observe "inflight==0" with a job still in flight.
		q.ctrlMu.Lock()
		if q.closed {
			q.ctrlMu.Unlock()
			for _, p := range refs {
				p.Release()
			}
			d.completeSafe(q, ring, br, StatusIOErr, 0, nil)
			return
		}
		j.mem = pinnedMem{refs: refs, gm: gm}
		q.inflight.Add(1)
		q.ctrlMu.Unlock()
		q.jobs <- j
	}
}

// irqWatchdogEvery is the IRQ watchdog tick (see irqWatchdog).
const irqWatchdogEvery = 100 * time.Millisecond

// irqWatchdog is the safety net against a lost completion interrupt.
// virtio-blk has no request timeout: if the guest misses the interrupt
// for a burst of completions it never looks at the used ring again, its
// queue stays full, it never kicks, and the device hangs forever with
// the daemon idle (seen on the bench: 512 requests outstanding, every
// worker parked). Per queue, when the used ring has not moved for a whole
// tick and holds completions the watchdog has not announced yet, inject
// one interrupt. Under load the cursor keeps moving and the watchdog stays
// silent; a quiet queue gets at most one spurious interrupt per burst,
// which virtio drivers ignore.
func (d *Device) irqWatchdog() {
	defer d.irqWG.Done()
	t := time.NewTicker(irqWatchdogEvery)
	defer t.Stop()
	n := len(d.vqs)
	prev := make([]uint16, n)
	valid := make([]bool, n)
	announced := make([]uint16, n)
	var rings []*SplitRing
	for {
		select {
		case <-d.stop:
			return
		case <-t.C:
		}
		rings = rings[:0]
		d.mu.Lock()
		for _, q := range d.vqs {
			rings = append(rings, q.ring)
		}
		d.mu.Unlock()
		for i, ring := range rings {
			if ring == nil {
				valid[i] = false
				continue
			}
			u := ring.UsedCount()
			if !valid[i] {
				// First sight of this ring (or after a reset): baseline.
				prev[i], announced[i], valid[i] = u, u, true
				continue
			}
			if u == prev[i] && u != announced[i] {
				q := d.vqs[i]
				announced[i] = u
				q.irqPending.Store(true)
				d.flushIRQ(q)
				if d.dbg {
					d.logf("irq watchdog q%d: announced quiet used=%d\n", i, u)
				}
			}
			prev[i] = u
		}
	}
}

func (d *Device) injectIRQ(idx uint32) {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], idx)
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, d.devFD.Fd(),
		iocVQInjectIRQ, uintptr(unsafe.Pointer(&b[0]))); errno != 0 && d.dbg {
		d.logf("injectIRQ q%d: %v\n", idx, errno)
	}
}

// SetCapacity updates the device's virtio-blk configuration space with a
// new disk size and injects the config-change interrupt, so a connected
// guest kernel re-reads the capacity (virtio-blk's config change handler
// updates the gendisk size: the block device grows live, no detach).
// The capacity field is the first u64 (512-byte sectors) of the config
// space.
func (d *Device) SetCapacity(sizeBytes uint64) error {
	c := ConfigSpace(sizeBytes, d.nq)
	// struct vduse_config_data { u32 offset; u32 length; u8 buffer[] }
	hdr := [8]byte{}
	binary.LittleEndian.PutUint32(hdr[0:], 0) // capacity @0
	binary.LittleEndian.PutUint32(hdr[4:], 8) // 8 bytes
	buf := append(hdr[:], c[:8]...)           //
	if _, err := ioctl(d.devFD.Fd(), iocDevSetConfig, unsafe.Pointer(&buf[0])); err != nil {
		return fmt.Errorf("vduse set_config: %w", err)
	}
	if _, err := ioctl(d.devFD.Fd(), iocDevInjectConfigIRQ, nil); err != nil {
		return fmt.Errorf("vduse config irq: %w", err)
	}
	return nil
}

// execIO drives one data-bearing request (IN/OUT) through the backend.
//
// A guest 1 MiB request arrives as a chain of many small segments (the
// guest splits by page/merging rules; we see ~146 segments per 1 MiB).
// Handing each segment to the backend separately turns one block
// request into hundreds of cluster round-trips: at ~150µs per parallel
// replication fan-out that is 20-40ms per megabyte, which dominated the
// VDUSE write latency. The backend's own fast path is one big
// ReadAt/WriteAt (one fan-out per object), so we coalesce: contiguous
// guest mappings (the common case — the vDPA DMA layer hands us one
// large IOVA region split into page-sized descriptors) are sliced and
// passed straight through; when a mapping boundary splits the chain we
// fall back to a gather/scatter through a scratch buffer so the backend
// still sees a single contiguous call.
func (d *Device) execIO(gm SliceGuestMem, segs []Seg, wantWrite bool, off int64) (int, uint8) {
	if len(segs) == 0 {
		return 0, StatusOK
	}
	total := 0
	for _, sg := range segs {
		total += int(sg.Len)
	}
	if total == 0 {
		return 0, StatusOK
	}
	if off+int64(total) > int64(d.be.Size()) {
		return 0, StatusIOErr
	}
	// Fast path: every segment slices out of one contiguous guest
	// mapping. Guest request buffers virtually always qualify; the
	// check is a per-segment Lookup under an RLock (nanoseconds).
	if total <= maxReqBytes {
		buf, ok := d.coalesce(gm, segs, total)
		if ok {
			var n int
			var err error
			if wantWrite {
				n, err = d.be.WriteAt(buf, off)
			} else {
				n, err = d.be.ReadAt(buf, off)
			}
			if err != nil {
				return n, StatusIOErr
			}
			return n, StatusOK
		}
	}
	// Slow path: gather (OUT) or scatter (IN) through scratch.
	scratch := getScratch(total)
	defer putScratch(scratch)
	if wantWrite {
		pos := 0
		for _, sg := range segs {
			b, err := gm.Slice(sg.Addr, int(sg.Len))
			if err != nil {
				return 0, StatusIOErr
			}
			copy(scratch[pos:], b)
			pos += int(sg.Len)
		}
		n, err := d.be.WriteAt(scratch, off)
		if err != nil {
			return n, StatusIOErr
		}
		return n, StatusOK
	}
	n, err := d.be.ReadAt(scratch, off)
	if err != nil {
		return n, StatusIOErr
	}
	pos := 0
	for _, sg := range segs {
		if pos >= n {
			break
		}
		b, serr := gm.Slice(sg.Addr, int(sg.Len))
		if serr != nil {
			return n, StatusIOErr
		}
		m := copy(b, scratch[pos:])
		pos += m
	}
	return n, StatusOK
}

// execRead is the IN path with read-ahead (ideas §3.8). The tracker
// (q.ra, nil when disabled) either serves the request from a cached
// window, or asks us to fetch a wider window: the guest receives the
// first n bytes of the fetch, the tail is cached for the run.
func (d *Device) execRead(q *queueState, gm SliceGuestMem, segs []Seg, off int64) (int, uint8) {
	total := 0
	for _, sg := range segs {
		total += int(sg.Len)
	}
	if total == 0 {
		return 0, StatusOK
	}
	if off+int64(total) > int64(d.be.Size()) {
		return 0, StatusIOErr
	}
	ra := q.ra
	if ra == nil {
		return d.execIO(gm, segs, false, off)
	}
	prefetch, tok, hitSlice, hit := ra.planRead(off, total, int64(d.be.Size()))
	if hit {
		// Serve from the cached window: scatter into the guest chain.
		pos := 0
		for _, sg := range segs {
			if pos >= len(hitSlice) {
				break
			}
			b, err := gm.Slice(sg.Addr, int(sg.Len))
			if err != nil {
				return 0, StatusIOErr
			}
			pos += copy(b, hitSlice[pos:])
		}
		return pos, StatusOK
	}
	if prefetch <= total {
		return d.execIO(gm, segs, false, off)
	}
	// Widened fetch: read the window into scratch, serve the first
	// total bytes, cache the tail. The allocation is bounded by the
	// per-queue window (256 KiB default) and only happens at run
	// starts, not per request.
	win := make([]byte, prefetch)
	n, err := d.be.ReadAt(win, off)
	if err != nil {
		return n, StatusIOErr
	}
	if n > total {
		ra.keep(off+int64(total), win[total:n], tok)
		n = total
	}
	pos := 0
	for _, sg := range segs {
		if pos >= n {
			break
		}
		b, serr := gm.Slice(sg.Addr, int(sg.Len))
		if serr != nil {
			return n, StatusIOErr
		}
		pos += copy(b, win[pos:])
	}
	return pos, StatusOK
}

// coalesce returns one byte slice spanning the whole segment chain.
// ok=false means the chain crosses IOTLB mapping boundaries and the
// caller must gather/scatter through a copy.
func (d *Device) coalesce(gm SliceGuestMem, segs []Seg, total int) (buf []byte, ok bool) {
	if len(segs) == 1 {
		b, err := gm.Slice(segs[0].Addr, int(segs[0].Len))
		if err != nil {
			return nil, false
		}
		return b, true
	}
	// Contiguous guest IOVA: seg[k].Addr + seg[k].Len == seg[k+1].Addr
	// for all k, and one Slice over the whole span succeeds.
	addr := segs[0].Addr
	for i := range segs {
		if uint64(segs[i].Len) == 0 {
			continue
		}
		if i > 0 && segs[i].Addr != addr {
			return nil, false
		}
		addr += uint64(segs[i].Len)
	}
	b, err := gm.Slice(segs[0].Addr, total)
	if err != nil {
		return nil, false
	}
	return b, true
}

// exec runs one virtio-blk request and returns (status, bytes-written-
// into-the-guest). Guest buffers are used zero-copy straight from the
// IOTLB mappings: the backend preads/pwrites the guest pages directly,
// exactly like vhost-user does.
func (d *Device) exec(q *queueState, br *BlkReq, hdr BlkReqHeader) (uint8, uint32) {
	return d.execWith(q, br, hdr, d.gm)
}

// execWith is exec over an explicit guest-memory view (a job's pinnedMem
// on the data path).
func (d *Device) execWith(q *queueState, br *BlkReq, hdr BlkReqHeader, gm SliceGuestMem) (uint8, uint32) {
	off := int64(hdr.Sector) * 512
	// A read-only device refuses every request that mutates the image:
	// the F_RO advertisement is not advisory, the device is the
	// enforcement point (a misbehaving or compromised guest must not
	// write through).
	if d.ro {
		switch hdr.Type {
		case ReqOut, ReqDiscard, ReqZeroOut:
			return StatusIOErr, 0
		}
	}
	switch hdr.Type {
	case ReqIn:
		// VIRTIO_BLK_T_IN: the guest receives data, so every data
		// segment must be device-writeable (VRING_DESC_F_WRITE set).
		for _, sg := range br.DataSegs {
			if !sg.Write {
				if d.dbg {
					d.logf("exec IN: data seg %x not device-writeable\n", sg.Addr)
				}
				return StatusIOErr, 0
			}
		}
		n, st := d.execRead(q, gm, br.DataSegs, off)
		if d.dbg && st != StatusOK {
			d.logf("exec IN: sector %d segs %d: status %d\n", hdr.Sector, len(br.DataSegs), st)
		}
		return st, uint32(n)
	case ReqOut:
		for _, sg := range br.DataSegs {
			if sg.Write {
				return StatusIOErr, 0
			}
		}
		_, st := d.execIO(gm, br.DataSegs, true, off)
		q.ra.invalidate() // nil-safe; mutation breaks any prefetched window
		if d.dbg && st != StatusOK {
			d.logf("exec OUT: sector %d segs %d: status %d\n", hdr.Sector, len(br.DataSegs), st)
		}
		return st, 0
	case ReqFlush:
		if err := d.be.Flush(); err != nil {
			return StatusIOErr, 0
		}
		return StatusOK, 0
	case ReqGetID:
		// 20-byte serial: zeros (fixed by volume name upstream).
		for _, sg := range br.DataSegs {
			if sg.Write {
				n := int(sg.Len)
				if n > 20 {
					n = 20
				}
				b, err := gm.Slice(sg.Addr, n)
				if err == nil {
					for i := range b {
						b[i] = 0
					}
					return StatusOK, uint32(n)
				}
				return StatusIOErr, 0
			}
		}
		return StatusUnsupp, 0
	case ReqDiscard, ReqZeroOut:
		if (hdr.Type == ReqDiscard && !d.trim) || (hdr.Type == ReqZeroOut && !d.wz) {
			return StatusUnsupp, 0
		}
		// Data segs carry virtio_blk_discard_write_zeroes lists.
		for _, sg := range br.DataSegs {
			if sg.Write {
				return StatusIOErr, 0
			}
			b, err := gm.Slice(sg.Addr, int(sg.Len))
			if err != nil {
				return StatusIOErr, 0
			}
			for i := 0; i+16 <= len(b); i += 16 {
				seg, ok := ParseDiscardSeg(b[i:])
				if !ok {
					return StatusIOErr, 0
				}
				soff := int64(seg.Sector) * 512
				length := seg.NumSectors * 512
				if soff < 0 || soff+int64(length) > int64(d.be.Size()) {
					return StatusIOErr, 0
				}
				var err error
				if hdr.Type == ReqDiscard {
					err = d.be.Trim(soff, length)
				} else {
					// virtio flag bit 0 is BZVFLAG_NO_UNMAP: when set the
					// device must NOT free the space, so punching is only
					// allowed when the bit is clear.
					err = d.be.WriteZeroes(soff, length, seg.Flags&1 == 0)
				}
				if err != nil {
					return StatusIOErr, 0
				}
			}
		}
		q.ra.invalidate() // nil-safe; discard/zero drops prefetched windows
		return StatusOK, 0
	default:
		if d.dbg {
			d.logf("exec: unsupported request type=%d\n", hdr.Type)
		}
		return StatusUnsupp, 0
	}
}

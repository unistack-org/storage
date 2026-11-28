#!/bin/bash
# Shared settings and helpers for the equal-budget unistord vs Vitastor run.
set -uo pipefail

BUDGET=${BUDGET:-M}
case "$BUDGET" in
  M) CPUS=8-15,40-47; NCPU=16 ;;   # 8 physical cores, NUMA node0 (NVMe node)
  S) CPUS=12-15,44-47; NCPU=8 ;;   # 4 physical cores
  *) echo "unknown BUDGET $BUDGET"; exit 2 ;;
esac
MEM=8G
FIO_CPUS=6-7,38-39                # load generator, outside every budget
RUNTIME=${RUNTIME:-30}
RAMP=${RAMP:-5}
REPS=${REPS:-3}
TESTSIZE=4G                        # every job runs inside the first 4 GiB
RES=${RES:-/home/vtolstov/bench/cmp2-res}
VBASE=/mnt/sdsdata/vitastor-cmp
VLIB=/usr/local/bin/vitastor-cmp
VCONF=$VBASE/vitastor.conf
ETCD_URL=http://127.0.0.1:12379

log() { echo "[$(date +%T)] $*"; }

slice_setup() { # slice
  sudo -n systemctl set-property --runtime "$1" AllowedCPUs=$CPUS AllowedMemoryNodes=0 \
    MemoryMax=$MEM CPUAccounting=yes MemoryAccounting=yes
}

slice_cpu_ns() { systemctl show "$1" -p CPUUsageNSec --value; }
slice_mem_peak() { systemctl show "$1" -p MemoryPeak --value; }

# NVMe requests that lost their interrupt and were reaped by the 5 s
# timeout ("completion polled"). Each one stalls a request for ~5.07 s, so
# a repetition that saw any is not a valid measurement. Counted from the
# kernel journal since a unix timestamp: the dmesg ring wraps within minutes
# on this host (MCE flood), so a before/after dmesg count goes negative.
nvme_timeouts_since() { sudo -n journalctl -k --since "@$1" --no-pager -q | grep -c 'timeout, completion polled'; }

check_affinity() { # unit -> prints Cpus_allowed_list of its main pid
  local pid
  pid=$(systemctl show -p MainPID --value "$1")
  echo "$1 pid=$pid $(grep Cpus_allowed_list /proc/$pid/status 2>/dev/null)"
}

# fio_job <outdir> <name> <dev> <slice> <fio args...>
# Runs REPS repetitions; each rep records slice CPU and the NVMe timeout
# count before/after (nvme_to= in cpu.txt; summary.py drops reps where it is
# non-zero). A fio that
# overruns runtime+ramp+60s is a hang: collect state and abort the whole run
# (never tear a VDUSE device down with I/O in flight).
fio_job() {
  local out=$1 name=$2 dev=$3 slice=$4; shift 4
  mkdir -p "$out"
  local r
  for r in $(seq 1 "$REPS"); do
    sync; sleep 3
    local c0 c1 t0 t1 s0 nto
    s0=$(date +%s)
    c0=$(slice_cpu_ns "$slice"); t0=$(date +%s%N)
    sudo -n timeout --signal=KILL $((RUNTIME + RAMP + 60)) taskset -c $FIO_CPUS /usr/bin/fio \
      --ioengine=libaio --direct=1 --time_based --runtime=$RUNTIME --ramp_time=$RAMP \
      --group_reporting --output-format=json --name="$name" --filename="$dev" --size=$TESTSIZE "$@" \
      > "$out/${name}_r$r.json" 2> "$out/${name}_r$r.err"
    local rc=$?
    t1=$(date +%s%N); c1=$(slice_cpu_ns "$slice")
    nto=$(nvme_timeouts_since "$s0")
    echo "$name r$r rc=$rc cpu_ns=$((c1 - c0)) wall_ns=$((t1 - t0)) nvme_to=$nto" >> "$out/cpu.txt"
    [ "$nto" != 0 ] && log "NVMe timeouts during $name r$r: $nto — rep excluded from the median"
    if [ $rc -eq 137 ] || [ $rc -eq 124 ]; then
      log "HANG: $name r$r on $dev (rc=$rc) — collecting state, aborting"
      mkdir -p "$out/hang"
      curl -s --max-time 10 "http://127.0.0.1:6061/debug/pprof/goroutine?debug=2" -o "$out/hang/goroutines.txt" || true
      ps -eo pid,stat,wchan:32,cmd | grep -E "fio|unistord|vdpa|vitastor" > "$out/hang/ps.txt"
      cat /sys/block/$(basename "$dev")/inflight > "$out/hang/inflight.txt" 2>&1
      sudo -n dmesg -T | tail -60 > "$out/hang/dmesg.txt"
      touch "$RES/ABORT"
      return 1
    fi
    [ $rc -ne 0 ] && log "fio $name r$r rc=$rc: $(head -c 300 "$out/${name}_r$r.err")"
  done
  return 0
}

# The fixed job matrix, run against one block device.
run_matrix() { # outdir dev slice
  local out=$1 dev=$2 slice=$3
  log "prefill $dev"
  sudo -n taskset -c $FIO_CPUS /usr/bin/fio --name=prefill --filename="$dev" --ioengine=libaio \
    --direct=1 --rw=write --bs=1M --iodepth=16 --size=$TESTSIZE --output-format=json \
    > "$out/prefill.json" 2> "$out/prefill.err" || log "prefill rc=$?"
  for spec in \
    "randread4k-qd1   --rw=randread  --bs=4k --iodepth=1  --numjobs=1" \
    "randread4k-qd128 --rw=randread  --bs=4k --iodepth=32 --numjobs=4" \
    "randwrite4k-qd1  --rw=randwrite --bs=4k --iodepth=1  --numjobs=1" \
    "randwrite4k-qd128 --rw=randwrite --bs=4k --iodepth=32 --numjobs=4" \
    "read1m-qd16      --rw=read      --bs=1M --iodepth=16 --numjobs=1" \
    "write1m-qd16     --rw=write     --bs=1M --iodepth=16 --numjobs=1"; do
    # shellcheck disable=SC2086
    set -- $spec
    local name=$1; shift
    [ -e "$RES/ABORT" ] && return 1
    log "  $name on $dev"
    if [[ $name == *qd128 ]]; then
      iostat -x 1 $((RUNTIME + RAMP)) > "$out/${name}.iostat" 2>&1 &
    fi
    fio_job "$out" "$name" "$dev" "$slice" "$@" || return 1
    wait
  done
  echo "mem_peak=$(slice_mem_peak "$slice")" >> "$out/cpu.txt"
}

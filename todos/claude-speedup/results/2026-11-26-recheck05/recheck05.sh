#!/bin/bash
# recheck05.sh — does -ring-batch-wait act on the I/O path over NBD?
# For each wait value: daemon up (nbd), short QD1/QD32 fio, CPU profile, down.
. "$(dirname "$0")/common.sh"
D=$(dirname "$0")
RESBASE=${RESBASE:-/home/vtolstov/bench/res-recheck05}
fio1() { # name args...
  local name=$1; shift
  sudo -n timeout --signal=KILL 90 taskset -c $FIO_CPUS /usr/bin/fio --ioengine=libaio --direct=1 \
    --time_based --runtime=12 --ramp_time=2 --group_reporting --output-format=json \
    --name="$name" --filename=/dev/nbd0 --size=$TESTSIZE "$@" > "$RES/$name.json" 2> "$RES/$name.err"
  echo "$name rc=$?"
}
for w in ${WAITS:-0 5ms}; do
  export RES=$RESBASE/wait-$w; mkdir -p "$RES"
  export EXTRA="-local-direct-call"; [ "$w" != 0 ] && EXTRA="$EXTRA -ring-batch-wait=$w"
  log "=== wait=$w extra='$EXTRA' ==="
  bash $D/ours.sh up nbd || { log "up failed"; bash $D/ours.sh down nbd; continue; }
  fio1 rr-qd1 --rw=randread --bs=4k --iodepth=1 --numjobs=1
  fio1 rw-qd1 --rw=randwrite --bs=4k --iodepth=1 --numjobs=1
  ( curl -s --max-time 20 -o "$RES/cpu-rr32.prof" "http://127.0.0.1:6061/debug/pprof/profile?seconds=8" ) &
  fio1 rr-qd32 --rw=randread --bs=4k --iodepth=32 --numjobs=4
  wait
  bash $D/ours.sh down nbd
done
echo RECHECK-DONE

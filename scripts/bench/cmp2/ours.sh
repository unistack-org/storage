#!/bin/bash
# ours.sh up nbd|vduse|netlink | down nbd|vduse|netlink — unistord inside bench-ours.slice.
# Same data set as every previous bench run (/mnt/sdsdata/bench: 3 OSDs,
# rep 3, 64 PGs, volume vol0); O_DIRECT + io_uring, as tuned this session.
. "$(dirname "$0")/common.sh"
SLICE=bench-ours.slice
BIN=/usr/local/bin/unistord-cmp
CTL=/usr/local/bin/unistorctl-cmp
META=/mnt/sdsdata/bench/meta   # unistorctl must point at the daemon's meta dir (default /var/lib/unistord/meta is not writable by the bench user)
QUEUES=${QUEUES:-4}
EXTRA=${EXTRA:-}          # extra unistord flags for the step under test
# GOMEMLIMIT: soft Go heap cap for the daemon (e.g. 1GiB). Empty = unset.
GOMEMLIMIT=${GOMEMLIMIT:-}
# NBDCONNS: number of NBD connections (nbd-client -C). 1 = default (no -C).
# The system nbd-client 3.27.1 (Fedora 44) has no -C flag and segfaults on it,
# so a patched nbd-client (main branch, -C fixed) is installed at
# /usr/local/bin/nbd-client and takes PATH precedence.
NBDCONNS=${NBDCONNS:-1}
# NBDUNIX: 1 = also serve NBD on a unix domain socket and connect nbd-client
# over it (nbd-client -u <sock>) instead of TCP. Exercises the -listen-unix
# daemon flag (step 02b).
NBDUNIX=${NBDUNIX:-0}
NBDUNIX_SOCK=/run/unistord/nbd.sock

up() {
  local mode=$1
  # /dev/nbd0 must be free before the daemon starts: a device left attached
  # by an earlier run means fio would not measure the path this mode names.
  if [ "$(cat /sys/block/nbd0/size 2>/dev/null || echo 0)" -gt 0 ]; then
    log "ours: /dev/nbd0 is already attached before up ($mode) — detach it first"
    return 1
  fi
  slice_setup $SLICE
  local -a unixflag
  if [ "$NBDUNIX" = 1 ]; then
    unixflag=(-listen-unix "$NBDUNIX_SOCK")
  else
    # -listen-unix now defaults to a path; disable it explicitly so the
    # TCP baseline does not create an unused socket.
    unixflag=(-listen-unix "")
  fi
  # netlink mode: the daemon itself creates /dev/nbd0 via generic netlink
  # (NBD_CMD_CONNECT) — no nbd-client, no `export create`. vol0=0 pins the
  # device number so the bench can wait on /sys/block/nbd0.
  local -a netlinkflag
  if [ "$mode" = netlink ]; then
    netlinkflag=(-nbd-netlink vol0=0)
  else
    netlinkflag=()
  fi
  local -a envflags=(-E GOMAXPROCS=$NCPU)
  [ -n "$GOMEMLIMIT" ] && envflags+=(-E GOMEMLIMIT=$GOMEMLIMIT)
  log "ours: daemon ($mode, GOMAXPROCS=$NCPU, vduse-queues=$QUEUES, nbdunix=$NBDUNIX, netlink=${#netlinkflag[@]}, gomemlimit=${GOMEMLIMIT:-unset})"
  sudo -n systemd-run --quiet --slice=$SLICE --unit=bench-ours-d \
    --working-directory=/mnt/sdsdata/bench -p KillSignal=SIGTERM -p TimeoutStopSec=60 \
    "${envflags[@]}" \
    $BIN -cluster meta -osd 0@osd0 -osd 1@osd1 -osd 2@osd2 -crushmap map.txt -epoch 1 \
    -pg-num 64 -replicas 3 -direct -preallocate -async-ring 512 -vduse-queues $QUEUES \
    -listen 127.0.0.1:10809 -pprof 127.0.0.1:6061 -http 127.0.0.1:8443 -vduse vol0=sds-vol2 "${unixflag[@]}" "${netlinkflag[@]}" $EXTRA
  for i in $(seq 1 60); do curl -s --max-time 1 -o /dev/null http://127.0.0.1:6061/debug/pprof/ && break; sleep 1; done
  check_affinity bench-ours-d | tee $RES/ours-affinity-$mode.txt
  # A saved nbd-netlink export is replayed by the daemon at start and
  # attaches /dev/nbd0 over netlink on its own. In any mode but netlink
  # that silently changes the measured path (10-bench-anomalies.md,
  # anomaly 3), so refuse to run.
  if [ "$mode" != netlink ]; then
    $CTL -meta-dir $META export ls > $RES/ours-exports-$mode.txt 2>&1 \
      || { log "ours: export ls failed: $(head -c 300 $RES/ours-exports-$mode.txt)"; return 1; }
    if grep -q '^nbd-netlink:' $RES/ours-exports-$mode.txt \
        || [ "$(cat /sys/block/nbd0/size 2>/dev/null || echo 0)" -gt 0 ]; then
      log "ours: saved nbd-netlink export replayed (see $RES/ours-exports-$mode.txt) — remove it: $CTL -meta-dir $META export rm -type nbd-netlink <name>"
      return 1
    fi
  fi
  if [ "$mode" = vduse ]; then
    sudo -n vdpa dev add name sds-vol2 mgmtdev vduse
    for i in $(seq 1 30); do [ -b /dev/vda ] && break; sleep 1; done
    [ -b /dev/vda ] || { log "ours: /dev/vda not up"; return 1; }
    ls /sys/block/vda/mq/ | wc -l | xargs echo "vda hw queues:" | tee -a $RES/ours-affinity-$mode.txt
  elif [ "$mode" = netlink ]; then
    # The daemon created /dev/nbd0 itself via generic netlink (NBD_CMD_CONNECT)
    # during boot — no nbd-client, no `export create`. Just wait for the
    # kernel device to appear.
    log "ours: waiting for netlink /dev/nbd0"
    for i in $(seq 1 30); do [ "$(cat /sys/block/nbd0/size 2>/dev/null || echo 0)" -gt 0 ] && break; sleep 1; done
    [ "$(cat /sys/block/nbd0/size 2>/dev/null || echo 0)" -gt 0 ] || { log "ours: /dev/nbd0 not up (netlink)"; return 1; }
  else
    $CTL -meta-dir $META export create vol0 2>&1 | tee $RES/ours-export.txt
    local conns=""
    [ "$NBDCONNS" -gt 1 ] 2>/dev/null && conns="-C $NBDCONNS"
    local target
    if [ "$NBDUNIX" = 1 ]; then
      target="-u $NBDUNIX_SOCK"
      log "ours: nbd-client unix=$NBDUNIX_SOCK conns=$NBDCONNS"
    else
      target="127.0.0.1 10809"
      log "ours: nbd-client tcp conns=$NBDCONNS"
    fi
    # shellcheck disable=SC2086
    if ! sudo -n nbd-client $target /dev/nbd0 -N vol0 $conns > $RES/ours-nbd-client.txt 2>&1; then
      log "ours: nbd-client failed: $(tail -2 $RES/ours-nbd-client.txt)"
      return 1
    fi
    tail -2 $RES/ours-nbd-client.txt
    for i in $(seq 1 20); do [ "$(cat /sys/block/nbd0/size 2>/dev/null || echo 0)" -gt 0 ] && break; sleep 1; done
    [ "$(cat /sys/block/nbd0/size 2>/dev/null || echo 0)" -gt 0 ] || { log "ours: /dev/nbd0 not up"; return 1; }
  fi
}

down() {
  local mode=$1
  log "ours: down ($mode)"
  if [ "$mode" = netlink ]; then
    # No nbd-client and no export to remove: stopping the daemon cancels its
    # ctx, which disconnects the netlink device and closes the socketpair.
    :
  elif [ "$mode" = nbd ]; then
    # Disconnect the client and drop the export before the daemon stops
    # (NBD has its own graceful drain in serve()).
    sudo -n nbd-client -d /dev/nbd0 2>/dev/null || true
    $CTL -meta-dir $META export rm vol0 >/dev/null 2>&1 || true
  fi
  # Stop the daemon BEFORE detaching the VDUSE device: SIGTERM now quiesces
  # every VDUSE/VUB device synchronously (used ring written, IRQ injected,
  # guest block queue drained) before the process exits, so by the time
  # `vdpa dev del` runs the block queue is empty and
  # blk_mq_freeze_queue_wait returns immediately instead of D-state-hanging
  # on a queue that was never drained.
  sudo -n systemctl stop bench-ours-d 2>/dev/null
  sudo -n systemctl reset-failed bench-ours-d 2>/dev/null
  if [ "$mode" = vduse ]; then
    sudo -n timeout 60 vdpa dev del sds-vol2 || log "ours: vdpa dev del failed/timed out"
  fi
  sudo -n systemctl stop $SLICE 2>/dev/null
  sudo -n journalctl -u bench-ours-d --no-pager --since "-3h" 2>/dev/null \
    | grep -vE "connected export" | tail -40 > $RES/ours-journal-$mode.txt
}

"$@"

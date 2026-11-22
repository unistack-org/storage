#!/bin/bash
# run.sh — one budget, four columns, strictly sequential.
#   ours-nbd   : unistord, kernel NBD (nbd-client, 1 socket)
#   ours-netlink : unistord, kernel NBD via generic netlink (daemon creates /dev/nbd0, no nbd-client)
#   ours-vduse : unistord, VDUSE (our production path)
#   vit3-nbd   : Vitastor, 3 OSDs (same topology as ours), vitastor-nbd
#   vitN-nbd   : Vitastor, 1 OSD per physical core of the budget
. "$(dirname "$0")/common.sh"
D=$(dirname "$0")
mkdir -p "$RES"; rm -f "$RES/ABORT"
NV=$(( NCPU / 2 ))
COLS=${COLS:-"ours-nbd ours-vduse vit3-nbd vit${NV}-nbd"}
{
  echo "budget=$BUDGET cpus=$CPUS ncpu=$NCPU mem=$MEM runtime=$RUNTIME ramp=$RAMP reps=$REPS"
  uptime; grep -c "^processor" /proc/cpuinfo
  cat /sys/devices/system/cpu/cpu8/cpufreq/scaling_governor
  echo "nvme timeouts: $(sudo -n dmesg | grep -c 'timeout, completion polled')"
  echo "mce: $(sudo -n dmesg | grep -c 'Machine check events logged')"
} > "$RES/env-$BUDGET.txt"

for col in $COLS; do
  [ -e "$RES/ABORT" ] && break
  out=$RES/$BUDGET/$col
  mkdir -p "$out"
  log "=== $BUDGET / $col ==="
  case $col in
    ours-nbd)     bash $D/ours.sh up nbd     && run_matrix "$out" /dev/nbd0 bench-ours.slice; rc=$?
                [ -e "$RES/ABORT" ] || bash $D/ours.sh down nbd ;;
    ours-netlink) bash $D/ours.sh up netlink && run_matrix "$out" /dev/nbd0 bench-ours.slice; rc=$?
                [ -e "$RES/ABORT" ] || bash $D/ours.sh down netlink ;;
    ours-vduse)   bash $D/ours.sh up vduse   && run_matrix "$out" /dev/vda   bench-ours.slice; rc=$?
                [ -e "$RES/ABORT" ] || bash $D/ours.sh down vduse ;;
    vit*-nbd)   n=${col#vit}; n=${n%-nbd}
                bash $D/vit.sh up "$n" && run_matrix "$out" /dev/nbd1 bench-vit.slice; rc=$?
                [ -e "$RES/ABORT" ] || bash $D/vit.sh down ;;
  esac
  log "=== $col done rc=$rc ==="
  echo "nvme timeouts: $(sudo -n dmesg | grep -c 'timeout, completion polled') mce: $(sudo -n dmesg | grep -c 'Machine check events logged')" > "$out/hw-after.txt"
done
[ -e "$RES/ABORT" ] && log "ABORTED (hang) — stack left as is for inspection" || log "ALL DONE"
python3 -I $D/summary.py "$RES" > "$RES/summary-$BUDGET.txt" 2>&1
cat "$RES/summary-$BUDGET.txt"

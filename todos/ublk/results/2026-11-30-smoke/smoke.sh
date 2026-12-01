#!/bin/bash
# ublk smoke test on unibench (todos/ublk/04-smoke-test.md).
# Usage: smoke.sh <step> [args]. Every step prints its evidence and
# appends it to $R/<step>.txt. Nothing here touches /mnt/sdsdata/bench.
# A fio that overruns its timeout is NOT killed further: collect state,
# stop and hand over (D-state => reboot only by the owner).
set -uo pipefail
B=/mnt/sdsdata/ublk-smoke            # scratch cluster: meta + 3 OSDs
R=$HOME/ublk-smoke/res
BIN=/usr/local/bin/unistord-ublk
CTLB=/usr/local/bin/unistorctl-ublk
HTTP=http://127.0.0.1:8453
UNIT=ublk-smoke-d
mkdir -p "$R"

log() { echo "[$(date +%T)] $*"; }
ctl() { "$CTLB" -meta-dir "$B/meta" "$@"; }
exp() { local sub=$1; shift; ctl export "$sub" -http "$HTTP" "$@"; }
dpid() { systemctl show -p MainPID --value "$UNIT"; }
dstate() { ps -eo pid,stat,cmd | awk '$2 ~ /^D/' | grep -v awk; }
ublk_dmesg() { sudo -n journalctl -k --since "@$1" -q --no-pager | grep -i ublk | grep -v "completion polled"; }
dev_of() { # export name -> /dev/ublkbN from `export ls`
  exp ls -type ublk 2>/dev/null | awk -v n="$1" '$1 == n { for (i = 2; i <= NF; i++) if ($i ~ /^dev=/) { sub("dev=", "", $i); print $i } }'
}

collect_hang() {
  mkdir -p "$R/hang"
  curl -s --max-time 10 "http://127.0.0.1:6071/debug/pprof/goroutine?debug=2" -o "$R/hang/goroutines.txt"
  ps -eo pid,stat,wchan:32,cmd | grep -E "fio|unistord|ublk" > "$R/hang/ps.txt"
  dstate > "$R/hang/dstate.txt"
  for p in $(awk '{print $1}' "$R/hang/dstate.txt"); do echo "== $p"; sudo -n cat /proc/$p/stack; done > "$R/hang/stacks.txt" 2>&1
  sudo -n dmesg -T | tail -100 > "$R/hang/dmesg.txt"
  log "HANG: state in $R/hang — nothing killed, hand over to the owner"
}

# fio with a hard wall-clock limit; rc 124/137 = hang.
fio_t() { # limit-seconds fio-args...
  local lim=$1; shift
  sudo -n timeout --signal=KILL "$lim" taskset -c 6-7,38-39 /usr/bin/fio "$@"
  local rc=$?
  if [ $rc -eq 124 ] || [ $rc -eq 137 ]; then collect_hang; fi
  return $rc
}

daemon_up() { # [extra daemon flags]
  sudo -n systemd-run --quiet --unit=$UNIT -p AllowedCPUs=8-15,40-47 \
    -p KillSignal=SIGTERM -p TimeoutStopSec=90 --working-directory=$B \
    $BIN -meta-dir meta -osd 0@osd0 -osd 1@osd1 -osd 2@osd2 -crushmap map.txt \
    -pg-num 64 -replicas 3 -create vol1:2G -create vol2:2G -create vol3:2G \
    -direct -async-ring 512 -listen 127.0.0.1:10819 -listen-unix "" \
    -http 127.0.0.1:8453 -pprof 127.0.0.1:6071 "$@"
  local i
  for i in $(seq 1 60); do curl -s --max-time 1 -o /dev/null "$HTTP/healthz" && { log "daemon up pid=$(dpid) $*"; return 0; }; sleep 1; done
  log "daemon did not come up"; sudo -n journalctl -u $UNIT --no-pager | tail -30; return 1
}

daemon_down() {
  local t0=$SECONDS
  sudo -n systemctl stop $UNIT; local rc=$?
  log "daemon stop rc=$rc in $((SECONDS - t0))s, result=$(systemctl show -p Result --value $UNIT)"
  sudo -n systemctl reset-failed $UNIT 2>/dev/null
}

journal() { sudo -n journalctl -u $UNIT --no-pager --since "@$1" | cut -c40-260; }

case "${1:-}" in
prep)
  pgrep -af "run\.sh|/fio |prof\.sh" | grep -v pgrep && { log "stand busy"; exit 1; }
  [ -n "$(dstate)" ] && { log "D-state present"; dstate; exit 1; }
  sudo -n modprobe ublk_drv && ls -l /dev/ublk-control
  grep UBLK /boot/config-$(uname -r)
  echo "existing ublk devices: $(ls /dev/ublkb* /dev/ublkc* 2>/dev/null | tr '\n' ' ')"
  [ -e "$B" ] && { log "$B exists — refusing to reuse"; exit 1; }
  mkdir -p $B/meta $B/osd0 $B/osd1 $B/osd2 && cp /mnt/sdsdata/bench/map.txt $B/
  sudo -n install -m 0755 ~/ublk-smoke/unistord /usr/local/bin/unistord-ublk
  sudo -n install -m 0755 ~/ublk-smoke/unistorctl /usr/local/bin/unistorctl-ublk
  sudo -n restorecon /usr/local/bin/unistord-ublk /usr/local/bin/unistorctl-ublk
  $BIN -version 2>&1 | head -1
  ;;
c1) # package tests on the real kernel
  cd /tmp && sudo -n ~/ublk-smoke/ublk.test -test.v -test.count=1 2>&1 | grep -E "^(=== RUN|--- |PASS|FAIL|ok|panic)|SKIP" | grep -v "=== RUN"
  echo "=== cmd/unistord ublk tests"
  sudo -n ~/ublk-smoke/unistord.test -test.v -test.count=1 -test.run 'UBLK|Ublk|ublk' 2>&1 | grep -E "^(--- |PASS|FAIL|ok|panic)"
  ;;
up) shift; daemon_up "$@" ;;
down) daemon_down ;;
c2) # create
  t0=$(date +%s)
  exp create -type ublk -devname u1 vol1; echo "rc=$?"
  exp ls
  d=$(dev_of u1); echo "device: $d"
  [ -b "$d" ] || { log "no block device"; exit 1; }
  echo "size: $(sudo -n blockdev --getsize64 $d) want $((2 << 30))"
  echo "queues: $(ls /sys/block/$(basename $d)/mq/ | wc -l)"
  echo "write cache: $(cat /sys/block/$(basename $d)/queue/write_cache) fua: $(cat /sys/block/$(basename $d)/queue/fua 2>/dev/null)"
  echo "discard max: $(cat /sys/block/$(basename $d)/queue/discard_max_bytes) wz max: $(cat /sys/block/$(basename $d)/queue/write_zeroes_max_bytes)"
  echo "--- kernel ublk lines:"; ublk_dmesg $t0
  ;;
c3) # integrity: three fio verify passes on the given export
  d=$(dev_of "${2:-u1}"); echo "device: $d"
  t0=$(date +%s)
  # numjobs > 1 needs disjoint ranges: jobs sharing a range overwrite each
  # other's blocks and verify fails with "bad header rand_seed" (fio, not ublk).
  # VSIZE per job (default 128M): the queue serves one request at a time
  # (no parallel dispatch yet), so 2 GiB of 4K verify takes > 20 min.
  local_vs=${VSIZE:-128M}
  for spec in "rw4k --rw=randwrite --bs=4k --iodepth=32 --numjobs=4 --offset_increment=512M" \
              "w1m --rw=write --bs=1M --iodepth=16 --numjobs=1" \
              "mix --rw=randwrite --bsrange=4k-1M --iodepth=16 --numjobs=2 --offset_increment=512M"; do
    set -- $spec; n=$1; shift
    log "fio verify $n"
    # --output: fio writes the result itself (sudo relays stdout through its
    # pty, so a redirect loses it if the wrapper dies).
    fio_t 1800 --name=v$n --filename=$d --ioengine=libaio --direct=1 --size=$local_vs "$@" \
      --verify=crc32c --verify_fatal=1 --do_verify=1 --group_reporting \
      --output-format=json --output=$R/c3-$n.json 2> $R/c3-$n.err
    rc=$?
    echo "$n rc=$rc err=$(head -c 300 $R/c3-$n.err | tr '\n' ' ')"
    python3 -I -c 'import json,sys; j=json.load(open(sys.argv[1])); 
for jb in j["jobs"]: print("  job", jb["jobname"], "error=%d" % jb["error"], "write %.0f IOPS" % jb["write"]["iops"], "verify-read %.0f IOPS" % jb["read"]["iops"], "read bytes %d" % jb["read"]["io_bytes"])' $R/c3-$n.json 2>&1
    echo "  verify errors in stderr: $(grep -c "bad header\|verify:\|crc" $R/c3-$n.err)"
    [ $rc -ne 0 ] && break
  done
  echo "--- kernel ublk lines:"; ublk_dmesg $t0
  ;;
c4) # read-only export vs nbd read of the same volume
  t0=$(date +%s)
  exp create -type ublk -devname w2 vol2 && d=$(dev_of w2) && echo "rw device $d"
  head -c $((64 << 20)) /dev/urandom > /tmp/ublk-smoke-pat
  sudo -n dd if=/tmp/ublk-smoke-pat of=$d bs=1M oflag=direct conv=fsync status=none; echo "write rc=$?"
  exp rm -type ublk w2; echo "rm rc=$?"
  exp create -type ublk -devname r2 -ro vol2 && d=$(dev_of r2) && echo "ro device $d"
  echo "ro flag: $(sudo -n blockdev --getro $d)"
  echo "pattern md5: $(md5sum < /tmp/ublk-smoke-pat | cut -c1-32)"
  echo "ublk ro md5: $(sudo -n dd if=$d bs=1M count=64 iflag=direct status=none | md5sum | cut -c1-32)"
  sudo -n dd if=/dev/zero of=$d bs=4k count=1 oflag=direct status=none; echo "write to ro device rc=$? (must be non-zero)"
  echo "ro md5 after write attempt: $(sudo -n dd if=$d bs=1M count=64 iflag=direct status=none | md5sum | cut -c1-32)"
  exp rm -type ublk r2; echo "rm rc=$?"
  if [ "$(cat /sys/block/nbd0/size 2>/dev/null || echo 0)" = 0 ]; then
    exp create -type nbd vol2 >/dev/null && sudo -n nbd-client 127.0.0.1 10819 /dev/nbd0 -N vol2 >/dev/null 2>&1
    echo "nbd md5:     $(sudo -n dd if=/dev/nbd0 bs=1M count=64 iflag=direct status=none | md5sum | cut -c1-32)"
    sudo -n nbd-client -d /dev/nbd0 >/dev/null 2>&1; exp rm -type nbd vol2 >/dev/null
  else echo "nbd0 busy — nbd compare skipped"; fi
  rm -f /tmp/ublk-smoke-pat
  echo "--- kernel ublk lines:"; ublk_dmesg $t0
  ;;
c6) # discard and write-zeroes keep neighbours intact
  d=$(dev_of "${2:-u1}"); echo "device: $d"
  head -c $((48 << 20)) /dev/urandom > /tmp/ublk-smoke-pat
  sudo -n dd if=/tmp/ublk-smoke-pat of=$d bs=1M oflag=direct conv=fsync status=none
  rd() { sudo -n dd if=$d bs=1M skip=$1 count=$2 iflag=direct status=none | md5sum | cut -c1-32; }
  pt() { dd if=/tmp/ublk-smoke-pat bs=1M skip=$1 count=$2 status=none | md5sum | cut -c1-32; }
  z16=$(head -c $((16 << 20)) /dev/zero | md5sum | cut -c1-32)
  sudo -n blkdiscard -o $((16 << 20)) -l $((8 << 20)) $d; echo "blkdiscard rc=$?"
  sudo -n blkdiscard -z -o $((24 << 20)) -l $((8 << 20)) $d; echo "blkdiscard -z rc=$?"
  echo "0-16M  neighbour: $([ "$(rd 0 16)" = "$(pt 0 16)" ] && echo intact || echo CHANGED)"
  echo "16-32M zeroes:    $([ "$(rd 16 16)" = "$z16" ] && echo zero || echo NOT-ZERO)"
  echo "32-48M neighbour: $([ "$(rd 32 16)" = "$(pt 32 16)" ] && echo intact || echo CHANGED)"
  rm -f /tmp/ublk-smoke-pat
  ;;
c7) # online resize 2G -> 3G
  d=$(dev_of "${2:-u1}")
  echo "before: $(sudo -n blockdev --getsize64 $d)"
  curl -s -X PUT -d '{"size":"3G"}' "$HTTP/v1/volumes/vol1/resize"; echo
  sleep 3
  echo "after:  $(sudo -n blockdev --getsize64 $d) want $((3 << 30))"
  journal $(( $(date +%s) - 10 )) | grep -i "resiz\|capacity\|ublk" | tail -5
  ;;
c8) # remove under load
  d=$(dev_of "${2:-u1}"); echo "device: $d"
  t0=$(date +%s)
  ( fio_t 180 --name=load --filename=$d --ioengine=libaio --direct=1 --rw=randwrite --bs=4k \
      --iodepth=32 --numjobs=4 --time_based --runtime=60 --size=1G --group_reporting --minimal \
      > $R/c8.terse 2> $R/c8.err; echo "fio rc=$?" > $R/c8.rc ) &
  sleep 8
  log "rm under load"; exp rm -type ublk "${2:-u1}"; echo "rm rc=$?"
  wait
  cat $R/c8.rc; echo "fio err: $(sort $R/c8.err | uniq -c | head -5 | tr '\n' ' ')"
  echo "device after rm: $(ls $d 2>&1)"; echo "ublk devs: $(ls /dev/ublkb* /dev/ublkc* 2>/dev/null | tr '\n' ' ')"
  echo "daemon alive: $(curl -s -o /dev/null -w %{http_code} --max-time 3 $HTTP/healthz)"
  echo "D-state: $(dstate | wc -l)"
  echo "--- kernel ublk lines:"; ublk_dmesg $t0
  ;;
c9) # 20 create/rm cycles, RSS
  p=$(dpid); r0=$(grep VmRSS /proc/$p/status)
  for i in $(seq 1 20); do
    exp create -type ublk -devname cyc vol3 >/dev/null || { echo "create $i failed"; break; }
    exp rm -type ublk cyc >/dev/null || { echo "rm $i failed"; break; }
  done
  echo "cycles done: $i"
  echo "RSS before: $r0"; echo "RSS after:  $(grep VmRSS /proc/$p/status)"
  echo "fds: $(sudo -n ls /proc/$p/fd | wc -l)  threads: $(grep Threads /proc/$p/status)"
  echo "ublk devs: $(ls /dev/ublkb* /dev/ublkc* 2>/dev/null | tr '\n' ' ')"
  ;;
c10) # replay at start + clean SIGTERM with a device up
  t0=$(date +%s)
  exp create -type ublk -devname rp vol3 && d=$(dev_of rp) && echo "device $d"
  head -c $((8 << 20)) /dev/urandom > /tmp/ublk-smoke-pat
  sudo -n dd if=/tmp/ublk-smoke-pat of=$d bs=1M oflag=direct conv=fsync status=none
  daemon_down
  echo "after stop: ublk devs: $(ls /dev/ublkb* /dev/ublkc* 2>/dev/null | tr '\n' ' ')"
  journal $t0 | grep -i "ublk\|exit\|shutdown\|signal" | tail -8
  daemon_up "${@:2}"
  sleep 2
  d=$(dev_of rp); echo "replayed device: $d"
  journal $t0 | grep -i "replay" | tail -3
  echo "pattern md5: $(md5sum < /tmp/ublk-smoke-pat | cut -c1-32)"
  echo "replay  md5: $(sudo -n dd if=$d bs=1M count=8 iflag=direct status=none | md5sum | cut -c1-32)"
  rm -f /tmp/ublk-smoke-pat
  echo "--- kernel ublk lines:"; ublk_dmesg $t0
  ;;
c11) # cpu profile during fio: IO must not stop
  d=$(dev_of "${2:-u1}"); echo "device: $d"
  ( fio_t 180 --name=prof --filename=$d --ioengine=libaio --direct=1 --rw=randread --bs=4k \
      --iodepth=32 --numjobs=4 --time_based --runtime=45 --size=1G --group_reporting \
      --write_iops_log=$R/c11 --log_avg_msec=1000 --minimal > $R/c11.terse 2> $R/c11.err; echo "fio rc=$?" > $R/c11.rc ) &
  sleep 5
  curl -s --max-time 60 "http://127.0.0.1:6071/debug/pprof/profile?seconds=30" -o $R/c11-cpu.prof; echo "profile bytes: $(stat -c %s $R/c11-cpu.prof)"
  wait; cat $R/c11.rc
  awk -F', ' '{s[int($1/1000)] += $2} END {z = 0; for (k in s) { n++; if (s[k] == 0) z++ }; print "seconds logged:", n, "seconds with 0 IOPS:", z}' $R/c11_iops.*.log
  awk -F';' '{printf "  read %s KiB/s %s IOPS\n", $7, $8}' $R/c11.terse
  ;;
state)
  echo "unit: $(systemctl is-active $UNIT)"; echo "ublk devs: $(ls /dev/ublkb* /dev/ublkc* 2>/dev/null | tr '\n' ' ')"
  echo "D-state: $(dstate | wc -l)"; exp ls 2>&1 | head -20
  ;;
clean)
  systemctl is-active -q $UNIT && daemon_down
  echo "ublk devs: $(ls /dev/ublkb* /dev/ublkc* 2>/dev/null | tr '\n' ' ')"
  echo "D-state: $(dstate | wc -l)"
  ;;
*) echo "usage: $0 prep|c1|up|c2|c3|c4|c6|c7|c8|c9|c10|c11|state|down|clean"; exit 2 ;;
esac

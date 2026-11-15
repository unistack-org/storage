#!/bin/bash
# vit.sh up <nosd> | down — Vitastor 3.2.3 inside bench-vit.slice.
# Mirrors Vitastor's own CI bring-up (tests/run_3osds.sh): etcd with a large
# max-txn-ops, the node monitor (lp_solve on PATH), file-backed OSDs laid out
# by `vitastor-disk simple-offsets`, a replicated 3/2 pool, failure_domain=osd.
. "$(dirname "$0")/common.sh"
SLICE=bench-vit.slice
ENVS=(-E LD_LIBRARY_PATH=$VLIB -E PATH=$VLIB/bin:/usr/bin:/usr/sbin)

etcd_put() { # key json
  local k v
  k=$(printf %s "$1" | base64 -w0); v=$(printf %s "$2" | base64 -w0)
  curl -s -X POST "$ETCD_URL/v3/kv/put" -d "{\"key\":\"$k\",\"value\":\"$v\"}" >/dev/null
}

unit() { # name cmd...
  local name=$1; shift
  # A leftover unit of the same name (e.g. vit-nbd failing on unmap after
  # down() already ran reset-failed) makes systemd-run refuse the name.
  sudo -n systemctl stop "$name" 2>/dev/null
  sudo -n systemctl reset-failed "$name" 2>/dev/null
  sudo -n systemd-run --quiet --slice=$SLICE --unit="$name" --working-directory=$VBASE \
    -p KillSignal=SIGTERM "${ENVS[@]}" "$@"
}

vcli() { sudo -n env LD_LIBRARY_PATH=$VLIB $VLIB/vitastor-cli --config_path $VCONF "$@" </dev/null; }

up() {
  local n=$1 size
  if [ "$n" -le 3 ]; then size=8G; else size=4G; fi
  sudo -n mkdir -p $VBASE
  echo '{"etcd_address":"'$ETCD_URL'","osd_network":"127.0.0.1/32"}' | sudo -n tee $VCONF >/dev/null
  slice_setup $SLICE
  log "vitastor: etcd"
  unit vit-etcd $VLIB/etcd --name etcd1 --data-dir $VBASE/etcd \
    --advertise-client-urls $ETCD_URL --listen-client-urls $ETCD_URL \
    --initial-advertise-peer-urls http://127.0.0.1:12380 --listen-peer-urls http://127.0.0.1:12380 \
    --initial-cluster etcd1=http://127.0.0.1:12380 --max-txn-ops=100000 \
    --auto-compaction-retention=10 --auto-compaction-mode=revision
  for i in $(seq 1 30); do curl -s $ETCD_URL/health | grep -q true && break; sleep 1; done
  etcd_put /vitastor/config/global '{"immediate_commit":"none","client_enable_writeback":false}'
  log "vitastor: mon"
  unit vit-mon $VLIB/node/bin/node $VLIB/mon/mon-main.js --config_path $VCONF
  log "vitastor: $n OSDs ($size each)"
  for i in $(seq 1 "$n"); do
    local f=$VBASE/osd$i.bin offs
    sudo -n truncate -s $size "$f"
    offs=$(sudo -n env LD_LIBRARY_PATH=$VLIB $VLIB/vitastor-disk simple-offsets --format options "$f" 2>/dev/null)
    # shellcheck disable=SC2086
    unit vit-osd$i $VLIB/vitastor-osd --osd_num $i --config_path $VCONF $offs \
      --journal_sector_buffer_count 1024 --min_flusher_count 16
  done
  etcd_put /vitastor/config/pools '{"1":{"name":"testpool","scheme":"replicated","pg_size":3,"pg_minsize":2,"pg_count":64,"failure_domain":"osd"}}'
  log "vitastor: waiting for 64 active PGs"
  local ok=0
  for i in $(seq 1 120); do
    if vcli status 2>/dev/null | grep -qE "64 active"; then ok=1; break; fi
    sleep 2
  done
  vcli status 2>&1 | head -20 > $RES/vit-status-$n.txt
  [ $ok -eq 1 ] || { log "vitastor: pool did not become active"; return 1; }
  vcli create -s 4G -p testpool img1 >/dev/null 2>&1 || true
  log "vitastor: nbd map"
  unit vit-nbd $VLIB/vitastor-nbd map --config_path $VCONF --image img1 --dev_num 1 --foreground 1
  for i in $(seq 1 30); do
    [ "$(cat /sys/block/nbd1/size 2>/dev/null || echo 0)" -gt 0 ] && break; sleep 1
  done
  [ "$(cat /sys/block/nbd1/size 2>/dev/null || echo 0)" -gt 0 ] || { log "vitastor: /dev/nbd1 not up"; return 1; }
  for u in vit-etcd vit-mon vit-osd1 vit-nbd; do check_affinity $u; done | tee $RES/vit-affinity-$n.txt
}

down() {
  log "vitastor: down"
  sudo -n env LD_LIBRARY_PATH=$VLIB $VLIB/vitastor-nbd unmap /dev/nbd1 2>/dev/null || true
  sudo -n systemctl stop $SLICE 2>/dev/null
  for u in $(systemctl list-units --all --no-legend 'vit-*' | awk '{print $1}'); do
    sudo -n systemctl reset-failed "$u" 2>/dev/null
  done
  sudo -n rm -rf $VBASE/etcd $VBASE/osd*.bin
}

"$@"

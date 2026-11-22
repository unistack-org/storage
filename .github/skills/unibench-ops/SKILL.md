---
name: unibench-ops
description: Operational runbook for the unibench bench host (192.168.1.100) — build/deploy unistord-cmp, run cmp2 benches, and recover the host after hangs. Use when a task touches the unibench host, the cmp2 bench, or a stuck/hung bench host.
---

# unibench host operations

`unibench` = 192.168.1.100, user `vtolstov`, ProxyJump `vtolstov@89.223.81.126`,
IdentityFile `~/.ssh/vtolstov`. Always add `-o ConnectTimeout=15` to ssh.
sudo is passwordless (`sudo -n`). Long ssh sessions time out ("Timeout, server ...
not responding"), but nohup'd remote processes keep running — detach the local
ssh session (stop_bash) and poll the remote log file instead.

## CRITICAL: D-state hang → reboot only via `sysrq b`

If the host hangs with processes in D state (uninterruptible kernel sleep —
e.g. `vdpa dev del` stuck in `blk_mq_freeze_queue_wait` after a VDUSE I/O
error, or any block/vdpa wedge), the **only** reliable reboot is the magic
SysRq key `b` (immediate reboot, no sync):

- From a local console on the host: `echo b > /proc/sysrq-trigger` (as root).
- Remotely, if the host still answers: `sudo -n sh -c 'echo b > /proc/sysrq-trigger'`.
- If the host is fully unresponsive (ssh refused, no console), use the
  out-of-band path (IPMI/iLO/VM console) to send Ctrl+Alt+SysRq+B.

Do **not** try `sudo reboot`/`systemctl reboot` first: with a wedged block
subsystem the reboot path itself can hang in D state, and you lose the host
for much longer. `sysrq b` skips the clean-shutdown path entirely.

D-state processes cannot be killed (`kill -9` is a no-op); do not waste time
on them. Check for them with `ps -eo pid,stat,comm | awk '$2 ~ /D/"` and
inspect `/proc/<pid>/stack` to confirm the wedge.

## Post-reboot recovery checklist (before any bench)

After the host comes back (poll `ssh ... 'uptime'` until rc=0; boot takes
~35-40 min on this box), verify and restore:

1. No D-state procs, no unistord procs, `/dev/vda` gone, `/sys/class/vduse/`
   empty (only `control`), `bench-ours-d` inactive.
2. **Load the VDUSE kernel modules** — they do NOT auto-load at boot.
   Load them **one per command**:
   `sudo -n modprobe vduse && sudo -n modprobe virtio_vdpa && sudo -n modprobe vdpa`.
   Do NOT use `modprobe vduse virtio_vdpa vdpa` in one call: modprobe treats
   the extra names as *parameters* to `vduse` (dmesg: `vduse: unknown
   parameter 'virtio_vdpa' ignored`) and `virtio_vdpa` silently stays
   unloaded. Without `virtio_vdpa` the daemon starts fine and `vdpa dev add`
   returns rc=0, but **`/dev/vda` never appears** (bench fails with
   `/dev/vda not up`). Verify all three:
   `for m in vduse virtio_vdpa vdpa; do [ -d /sys/module/$m ] && echo "$m OK" || echo "$m MISSING"; done`.
   Without `vduse` the daemon dies with `/dev/vduse/control: no such file or directory`.
3. **Mount the data volume** — `/dev/mapper/vg-sdsdata` (300G xfs) is not in
   fstab: `sudo -n mount /dev/mapper/vg-sdsdata /mnt/sdsdata`. The bench data
   (3 OSDs, meta, map.txt) lives in `/mnt/sdsdata/bench/`.
4. NVMe health: `sudo -n nvme smart-log /dev/nvme0|1` — critical_warning 0,
   media_errors 0.
5. LLM services (`llama-server`, `sglang`) auto-start on boot but are pinned
   to CPUs 0-5 — they do NOT overlap the bench budget (M = 8-15,40-47;
   fio = 6-7,38-39), so they can be left running.

## Build & deploy

```
GOWORK=off CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o /tmp/unistord-cmp ./cmd/unistord
scp /tmp/unistord-cmp unibench:/tmp/
# on host: stop bench-ours-d first (else "Text file busy"), then:
sudo -n cp /tmp/unistord-cmp /usr/local/bin/unistord-cmp
```

Test binary: `GOWORK=off CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go test -c -o /tmp/vduse.test ./pkg/vduse`.

## Run the cmp2 bench

```
cd /home/vtolstov/bench/cmp2 && nohup env BUDGET=M COLS="ours-vduse" \
  EXTRA="-local-direct-call" RES=/home/vtolstov/bench/cmp2-res-<tag> \
  bash run.sh > /home/vtolstov/bench/cmp2-res-<tag>-run.log 2>&1 &
```

- Budget M = 16 vCPUs (8-15,40-47), 8G mem, 30s runtime, 5s ramp, 3 reps, 4G test size.
- A full ours-vduse run takes ~15-20 min (prefill + 6 jobs × 3 reps).
- Hang detection: fio rc 137/124 → ABORT file + state collection in RES dir.
- On failure read `<RES>-run.log` and `<RES>/ours-journal-<mode>.txt` (journalctl
  of bench-ours-d).

## Known hazards

- **Hardware MCEs**: this host has a *persistent* corrected-error MCE stream
  (~1/sec, `MC27`, `mem/io: IO`, `Corrected error, no action required` —
  880+ events and climbing, seen across reboots). It is a hardware fault, not
  a code bug. A burst can trigger NVMe I/O timeouts and `I/O error, dev vda`
  → the VDUSE device wedges → D-state `vdpa` procs. Distinguish from code
  bugs: check `sudo -n dmesg | grep -c "Machine check events logged"`
  before/after, NVMe SMART, and whether the MCE count is still climbing. If a
  run dies with `I/O error, dev vda` and the MCE count jumped, it is the
  hardware — reboot (sysrq b) and re-run; the next attempt may pass.
- **Orphaned fio children on abort**: when the bench timeout SIGKILLs the
  parent fio (rc=137), the `numjobs` children (4 procs) survive and keep
  hammering `/dev/vda`. `kill -9` on them can push them into D-state, wedging
  the VDUSE device so `vdpa dev del` hangs. If a run aborts, check
  `pgrep -a fio` and kill the children **before** `vdpa dev del`.
- After an unclean daemon death `/dev/nbd0` can stay "connected" (dead):
  `sudo -n nbd-client -d /dev/nbd0`.
- CLI gotcha: ALL unistord flags must precede the positional volume name.

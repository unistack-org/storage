#!/bin/bash
# prof.sh — CPU/heap/goroutine profiles of unistord under the M budget.
. "$(dirname "$0")/common.sh"
D=$(dirname "$0")
P=${P:-/home/vtolstov/bench/prof}
mkdir -p "$P"
export RES=$P

fio_bg() { # dev name args...
  local dev=$1 name=$2; shift 2
  sudo -n taskset -c $FIO_CPUS /usr/bin/fio --ioengine=libaio --direct=1 --time_based --runtime=40 \
    --group_reporting --name="$name" --filename="$dev" --size=4G "$@" > "$P/$name.fio.txt" 2>&1 &
}

snap() { # tag
  local tag=$1 pid
  pid=$(systemctl show -p MainPID --value bench-ours-d)
  curl -s --max-time 30 "http://127.0.0.1:6061/debug/pprof/profile?seconds=15" -o "$P/cpu-$tag.prof"
  curl -s --max-time 10 "http://127.0.0.1:6061/debug/pprof/heap" -o "$P/heap-$tag.prof"
  curl -s --max-time 10 "http://127.0.0.1:6061/debug/pprof/goroutine?debug=1" -o "$P/gor-$tag.txt"
  sudo -n cat /proc/$pid/smaps_rollup > "$P/smaps-$tag.txt"
  grep -E "VmRSS|VmHWM|Threads" /proc/$pid/status > "$P/status-$tag.txt"
}

bash $D/ours.sh up nbd >/dev/null 2>&1
fio_bg /dev/nbd0 rr-nbd --rw=randread --bs=4k --iodepth=32 --numjobs=4
sleep 10; snap nbd-rr; wait
bash $D/ours.sh down nbd >/dev/null 2>&1

bash $D/ours.sh up vduse >/dev/null 2>&1
fio_bg /dev/vda rr-vduse --rw=randread --bs=4k --iodepth=32 --numjobs=4
sleep 10; snap vduse-rr; wait
fio_bg /dev/vda seq-vduse --rw=read --bs=1M --iodepth=16 --numjobs=1
sleep 10
curl -s --max-time 10 "http://127.0.0.1:6061/debug/pprof/goroutine?debug=2" -o "$P/gor2-vduse-seq.txt"
snap vduse-seq; wait
fio_bg /dev/vda rw-vduse --rw=randwrite --bs=4k --iodepth=32 --numjobs=4
sleep 10; snap vduse-rw; wait
bash $D/ours.sh down vduse >/dev/null 2>&1
echo PROF-DONE

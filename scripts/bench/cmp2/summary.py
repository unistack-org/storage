"""Summarise cmp2 results: median IOPS / MB/s, p99 and max clat, cores, IOPS per core.

Repetitions during which the NVMe lost an interrupt (nvme_to > 0 in cpu.txt)
are left out of the medians and counted in the 'T' mark.
"""
import json
import os
import re
import statistics
import sys

res = sys.argv[1]
W = 45  # column width
JOBS = ["randread4k-qd1", "randread4k-qd128", "randwrite4k-qd1",
        "randwrite4k-qd128", "read1m-qd16", "write1m-qd16"]


def load(path):
    try:
        with open(path) as f:
            txt = f.read()
        return json.loads(txt[txt.index("{"):])
    except Exception:
        return None


def cpu(out):
    m = {}
    try:
        for line in open(os.path.join(out, "cpu.txt")):
            g = re.match(r"(\S+) r(\d+) rc=(\d+) cpu_ns=(\d+) wall_ns=(\d+)(?: nvme_to=(-?\d+))?", line)
            if g:
                m[(g[1], int(g[2]))] = (int(g[3]), int(g[4]) / max(int(g[5]), 1), int(g[6] or 0))
    except OSError:
        pass
    return m


for budget in sorted(d for d in os.listdir(res) if os.path.isdir(os.path.join(res, d))):
    bdir = os.path.join(res, budget)
    cols = sorted(os.listdir(bdir))
    print(f"\n### budget {budget}")
    hdr = f"{'job':<18}" + "".join(f"{c:>{W}}" for c in cols)
    print(hdr)
    print(f"{'':<18}" + "".join(f"{'IOPS|MBps   p99us   maxms  cores  /core':>{W}}" for _ in cols))
    for job in JOBS:
        row = f"{job:<18}"
        for c in cols:
            out = os.path.join(bdir, c)
            cm = cpu(out)
            vals = []
            for r in (1, 2, 3):
                j = load(os.path.join(out, f"{job}_r{r}.json"))
                if not j:
                    continue
                jb = j["jobs"][0]
                if jb.get("error"):
                    vals.append(("ERR", 0, 0, 0, 0))
                    continue
                d = "read" if "read" in job else "write"
                io = jb[d]
                v = io["bw"] / 1024 if "1m" in job else io["iops"]
                p99 = io.get("clat_ns", {}).get("percentile", {}).get("99.000000", 0) / 1000
                mx = io.get("clat_ns", {}).get("max", 0) / 1e6
                _, cores, nvme_to = cm.get((job, r), (0, 0, 0))
                vals.append((v, p99, cores, mx, nvme_to))
            ok = [x for x in vals if x[0] != "ERR"]
            # Reps hit by an NVMe timeout are not measurements of the
            # storage under test; if every rep was hit, show them anyway
            # (the mark says so).
            clean = [x for x in ok if x[4] == 0]
            hit = len(ok) - len(clean)
            if clean:
                ok = clean
            if not vals:
                row += f"{'-':>{W}}"
            elif not ok:
                row += f"{'fio error':>{W}}"
            else:
                v = statistics.median(x[0] for x in ok)
                p = statistics.median(x[1] for x in ok)
                cr = statistics.median(x[2] for x in ok)
                spread = (max(x[0] for x in ok) - min(x[0] for x in ok)) / v * 100 if v else 0
                per = v / cr if cr else 0
                mx = max(x[3] for x in ok)
                mark = ("!" if spread > 20 else " ") + (f"T{hit}" if hit else "  ")
                row += f"{v:>10.0f}{mark}{p:>8.0f}{mx:>8.0f}{cr:>7.2f}{per:>9.0f}"
        print(row)
    for c in cols:
        try:
            mp = [l for l in open(os.path.join(bdir, c, "cpu.txt")) if l.startswith("mem_peak")]
            print(f"{c}: {mp[-1].strip() if mp else 'mem_peak=?'}")
        except OSError:
            pass
print("\n'!' = spread between the repetitions > 20%; 'Tn' = n repetitions saw NVMe timeouts"
      " (\"completion polled\") and are excluded, unless all were hit;"
      " maxms = max clat over the kept repetitions; 1m jobs are MB/s; cores = slice CPU / wall time.")

#!/usr/bin/env python3
"""Compare subscriber wakeup runs (run_notify_parallel.bash, run_cstate.bash).

Pools every sample of every iteration of a case and prints, per case and mode,
percentiles in microseconds of:

  notify    daemon time spent writing the eventfds of one publish (ipc_notify_ns)
  pubipc    the publisher's whole publish request, reply included (publish_ipc_ns)
  e2e       publisher stamp to subscriber callback, every subscriber
  first     per message, the e2e of the subscriber that ran first
  last      per message, the e2e of the subscriber that ran last (the worst one)
  spread    per message, last minus first

Only messages that every subscriber of the case received count for first,
last and spread.
"""

import csv
import glob
import os
import sys
from collections import defaultdict

PCTS = [0.5, 0.99, 0.999, 1.0]
ORDER = ["serial", "cstate_on", "cstate_off", "on", "off_all", "c1_all", "off_rt", "c1_rt"]
METRICS = ("notify", "pubipc", "e2e", "first", "last", "spread")


def pct(sorted_vals, q):
    if not sorted_vals:
        return float("nan")
    if q >= 1.0:
        return sorted_vals[-1]
    return sorted_vals[min(len(sorted_vals) - 1, int(q * len(sorted_vals)))]


def load(case_dir):
    m = {k: [] for k in METRICS}
    for it in sorted(glob.glob(os.path.join(case_dir, "iter_*"))):
        for f in glob.glob(os.path.join(it, "publisher_*_latencies.csv")):
            for r in csv.DictReader(open(f)):
                m["notify"].append(int(r["ipc_notify_ns"]) / 1e3)
                m["pubipc"].append(int(r["publish_ipc_ns"]) / 1e3)
        per_seq = defaultdict(list)
        subs = glob.glob(os.path.join(it, "subscriber_*_latencies.csv"))
        for f in subs:
            for r in csv.DictReader(open(f)):
                v = int(r["e2e_latency_ns"]) / 1e3
                m["e2e"].append(v)
                per_seq[(r["topic_idx"], r["seq"])].append(v)
        for vals in per_seq.values():
            if len(vals) < len(subs):
                continue
            lo, hi = min(vals), max(vals)
            m["first"].append(lo)
            m["last"].append(hi)
            m["spread"].append(hi - lo)
    for k in m:
        m[k].sort()
    return m


def main():
    root = sys.argv[1]
    modes = sorted(
        (os.path.basename(d) for d in glob.glob(os.path.join(root, "*")) if os.path.isdir(d)),
        key=lambda x: (ORDER.index(x) if x in ORDER else len(ORDER), x),
    )
    cases = sorted(
        {os.path.basename(p) for d in modes for p in glob.glob(os.path.join(root, d, "s*"))},
        key=lambda c: int(c[1:]) if c[1:].isdigit() else 0,
    )
    print("percentiles p50/p99/p99.9/max in us, pooled over iterations")
    for c in cases:
        print(f"\n== {c}")
        for mode in modes:
            d = os.path.join(root, mode, c)
            if not os.path.isdir(d):
                continue
            m = load(d)
            cells = [f"{mode:7s}", f"msgs={len(m['last'])}"]
            for k in METRICS:
                cells.append(k + " " + "/".join(f"{pct(m[k], q):.1f}" for q in PCTS))
            energy = os.path.join(d, "energy.txt")
            if os.path.exists(energy):
                cells.append(open(energy).readline().strip().replace("package_watts ", "pkgW="))
            print("  ".join(cells))


if __name__ == "__main__":
    main()

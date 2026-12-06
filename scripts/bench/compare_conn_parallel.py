#!/usr/bin/env python3
"""Compare serial and per-thread connections (run_conn_parallel.bash).

Pools every sample of every iteration and topic of a case (as the paper pools
its runs) and prints, per case and mode, percentiles in microseconds of:

  publish   loan to the last subscriber notified (bench "publish")
  wait      client-side time before the request is sent: socket_mtx wait
            (serial) or the per-thread connection lookup (ipc_req_ns)
  dlock     daemon-side wait for its metadata locks (ipc_lock_ns)
  e2e       publisher stamp to subscriber callback

thr4hi_s2 is also split into thread 0 (high priority) and the rest.
"""

import csv
import glob
import os
import sys

PCTS = [(0.5, "p50"), (0.99, "p99"), (0.999, "p99.9"), (1.0, "max")]


def pct(sorted_vals, q):
    if not sorted_vals:
        return float("nan")
    if q >= 1.0:
        return sorted_vals[-1]
    return sorted_vals[min(len(sorted_vals) - 1, int(q * len(sorted_vals)))]


def load(case_dir, topics=None):
    m = {"publish": [], "wait": [], "dlock": [], "e2e": []}
    published = measured = 0
    for f in glob.glob(os.path.join(case_dir, "iter_*", "publisher_*_latencies.csv")):
        t = int(os.path.basename(f).split("_")[1])
        if topics is not None and t not in topics:
            continue
        for r in csv.DictReader(open(f)):
            m["publish"].append(int(r["publish_latency_ns"]) / 1e3)
            m["wait"].append(int(r["ipc_req_ns"]) / 1e3)
            m["dlock"].append(int(r["ipc_lock_ns"]) / 1e3)
    for f in glob.glob(os.path.join(case_dir, "iter_*", "publisher_*_meta.csv")):
        t = int(os.path.basename(f).split("_")[1])
        if topics is not None and t not in topics:
            continue
        for r in csv.DictReader(open(f)):
            measured += int(r["measured_published"])
            published += 1
    for f in glob.glob(os.path.join(case_dir, "iter_*", "subscriber_*_latencies.csv")):
        t = int(os.path.basename(f).split("_topic_")[1].split("_")[0])
        if topics is not None and t not in topics:
            continue
        for r in csv.DictReader(open(f)):
            m["e2e"].append(int(r["e2e_latency_ns"]) / 1e3)
    for k in m:
        m[k].sort()
    return m, measured


def row(label, m, measured):
    cells = [label, f"n={len(m['publish'])}"]
    for k in ("publish", "wait", "dlock", "e2e"):
        cells.append(k + " " + "/".join(f"{pct(m[k], q):.1f}" for q, _ in PCTS))
    return "  ".join(cells)


def main():
    root = sys.argv[1]
    modes = [d for d in ("serial", "perthread") if os.path.isdir(os.path.join(root, d))]
    cases = sorted({os.path.basename(p) for d in modes for p in glob.glob(os.path.join(root, d, "*"))})
    print("percentiles p50/p99/p99.9/max in us, pooled over iterations and topics")
    for c in cases:
        print(f"\n== {c}")
        splits = [("all", None)]
        if c.startswith("thr4hi"):
            splits = [("thread0 (prio 85)", {0}), ("threads 1-3 (prio 80)", {1, 2, 3})]
        for label, topics in splits:
            for mode in modes:
                d = os.path.join(root, mode, c)
                if not os.path.isdir(d):
                    continue
                m, measured = load(d, topics)
                print(row(f"{mode:9s} {label}", m, measured))


if __name__ == "__main__":
    main()

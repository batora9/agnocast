#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compares the conditions of run_mixed_prio.bash.

For thread 0 (FIFO 85) and threads 1-3 (FIFO 80): the publish latency, and the
end-to-end latency the subscribers saw (message id = seq * 1000 + thread). For
the load: how late it woke. Pooled over iterations, with the per-iteration
medians to show whether an iteration differs from the others.

  python3 scripts/bench/compare_mixed_prio.py results/mixed_prio
"""

import csv
import glob
import os
import statistics
import sys

ID_STRIDE = 1000
GROUPS = [("thread 0 (FIFO 85)", {0}), ("threads 1-3 (FIFO 80)", {1, 2, 3})]


def quantile(values, q):
    v = sorted(values)
    return v[min(len(v) - 1, int(q * len(v)))]


def row(label, per_iter):
    pooled = [x for it in per_iter for x in it]
    if not pooled:
        return f"  {label:24s} (no samples)"
    meds = " ".join(f"{statistics.median(it) / 1e3:.1f}" for it in per_iter if it)
    return (
        f"  {label:24s} n={len(pooled):6d}  p50 {quantile(pooled, .5) / 1e3:8.1f}"
        f"  p99 {quantile(pooled, .99) / 1e3:8.1f}  p99.9 {quantile(pooled, .999) / 1e3:8.1f}"
        f"  max {max(pooled) / 1e3:8.1f}   iter p50: {meds}"
    )


def iters(cond_dir):
    return sorted(glob.glob(os.path.join(cond_dir, "iter_*"))
                  + glob.glob(os.path.join(cond_dir, "run_*", "iter_*")))


def publish(cond_dir, threads):
    out = []
    for it in iters(cond_dir):
        vals = []
        for t in threads:
            path = os.path.join(it, f"publisher_{t}_latencies.csv")
            if os.path.exists(path):
                vals += [int(r["publish_latency_ns"]) for r in csv.DictReader(open(path))]
        out.append(vals)
    return out


def e2e(cond_dir, threads):
    out = []
    for it in iters(cond_dir):
        vals = []
        for path in glob.glob(os.path.join(it, "subscriber_*_latencies.csv")):
            for r in csv.DictReader(open(path)):
                if int(r["seq"]) % ID_STRIDE in threads:
                    vals.append(int(r["e2e_latency_ns"]))
        out.append(vals)
    return out


def hog(cond_dir):
    out = []
    for it in iters(cond_dir):
        path = os.path.join(it, "hog.csv")
        if os.path.exists(path):
            out.append([int(r["lateness_ns"]) for r in csv.DictReader(open(path))])
    return out


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else "results/mixed_prio"
    conds = [c for c in ("base", "follow_nopi", "follow_prev", "follow") if os.path.isdir(os.path.join(root, c))]
    print("latencies in us")
    for title, fn in (("publish", publish), ("end-to-end", e2e)):
        print(f"\n== {title}")
        for name, threads in GROUPS:
            print(f" {name}")
            for c in conds:
                print(row(c, fn(os.path.join(root, c), threads)))
    print("\n== load (FIFO 82) wake-up lateness")
    for c in conds:
        print(row(c, hog(os.path.join(root, c))))


if __name__ == "__main__":
    main()

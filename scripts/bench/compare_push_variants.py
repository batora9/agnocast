#!/usr/bin/env python3
"""Compare the sweep-B results of run_push_variants.bash.

For each variant and subscriber count, prints the median over iterations of
the per-topic p50 of the publish metric, its daemon-side segments (work = the
per-subscriber receive done at publish time, notify = the eventfd writes), the
receive (ring take), and end-to-end latency. The last block fits the slope of
work and notify against S, i.e. the cost per subscriber.

usage: compare_push_variants.py results/push_opt [variant ...]
"""

import csv
import glob
import os
import statistics
import sys

METRICS = [
    ("publish", "publish"),
    ("work", "publish_ipc_work"),
    ("notify", "publish_ipc_notify"),
    ("pub_rtt", "publish_ipc"),
    ("receive", "receive_ipc"),
    ("e2e", "e2e"),
]
SUBS = [1, 4, 8, 12, 16, 20, 24, 28, 32]


def median_of(root, variant, s, metric, col="p50_us"):
    vals = []
    pattern = os.path.join(root, variant, "sweep_b", f"num_subscribers_{s}", "iter_*", "summary.csv")
    for path in glob.glob(pattern):
        with open(path) as f:
            for row in csv.DictReader(f):
                if row["metric"] == metric and row[col]:
                    vals.append(float(row[col]))
    return statistics.median(vals) if vals else None


def slope(xs, ys):
    pts = [(x, y) for x, y in zip(xs, ys) if y is not None]
    if len(pts) < 2:
        return None
    mx = sum(x for x, _ in pts) / len(pts)
    my = sum(y for _, y in pts) / len(pts)
    den = sum((x - mx) ** 2 for x, _ in pts)
    return sum((x - mx) * (y - my) for x, y in pts) / den if den else None


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        return 1
    root = sys.argv[1]
    variants = sys.argv[2:] or [
        v for v in ["base", "fast", "notify", "both"] if os.path.isdir(os.path.join(root, v))
    ]
    fmt = lambda v: "     -" if v is None else f"{v:6.1f}"
    for col, label in (("p50_us", "p50"), ("p999_us", "p99.9")):
        print(f"\n=== {label} (us) ===")
        print(f"{'variant':8s} {'S':>3s} " + " ".join(f"{name:>8s}" for name, _ in METRICS))
        for v in variants:
            for s in SUBS:
                row = [median_of(root, v, s, m, col) for _, m in METRICS]
                if all(x is None for x in row):
                    continue
                print(f"{v:8s} {s:3d} " + " ".join(f"  {fmt(x)}" for x in row))
    print("\n=== cost per subscriber (slope over S of the p50, us/subscriber) ===")
    print(f"{'variant':8s} {'work':>8s} {'notify':>8s} {'publish':>8s} {'e2e':>8s}")
    for v in variants:
        out = []
        for m in ("publish_ipc_work", "publish_ipc_notify", "publish", "e2e"):
            out.append(slope(SUBS, [median_of(root, v, s, m) for s in SUBS]))
        print(f"{v:8s} " + " ".join(f"  {fmt(x)}" for x in out))
    return 0


if __name__ == "__main__":
    sys.exit(main())

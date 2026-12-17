#!/usr/bin/env python3
"""Compare the conditions under <root>/<condition>/<case>/run_<n>/iter_<m>/
(pooled samples, us). Used by run_daemon_spin.bash and
run_daemon_regression.bash.

  python3 scripts/bench/compare_daemon_spin.py results/daemon_spin
"""
import csv
import glob
import os
import sys


def pct(v, q):
    if not v:
        return float('nan')
    v = sorted(v)
    return v[min(len(v) - 1, int(q * len(v)))]


def load(pattern, col):
    out = []
    for f in glob.glob(pattern):
        with open(f) as fh:
            for r in csv.DictReader(fh):
                x = r.get(col)
                if x not in (None, ''):
                    out.append(int(x) / 1000)
    return out


def main():
    root = sys.argv[1]
    order = ['base', 'pin', 'pin_spin', 'old', 'new', 'adaptive', 'fixed', 'prio90', 'prio80']
    conds = sorted((c for c in os.listdir(root) if os.path.isdir(os.path.join(root, c))),
                   key=lambda c: (order.index(c) if c in order else len(order), c))
    cases = sorted({os.path.basename(p) for c in conds for p in glob.glob(os.path.join(root, c, '*'))},
                   key=lambda s: (int(s[1:].split('s')[0]), int(s.split('s')[-1])))
    metrics = [
        ('e2e', 'subscriber_*_latencies.csv', 'e2e_latency_ns'),
        ('publish', 'publisher_*_latencies.csv', 'publish_latency_ns'),
        ('pub_ipc', 'publisher_*_latencies.csv', 'publish_ipc_ns'),
        ('ipc_up', 'publisher_*_latencies.csv', 'ipc_up_ns'),
        ('ipc_down', 'publisher_*_latencies.csv', 'ipc_down_ns'),
        ('receive', 'subscriber_*_latencies.csv', 'receive_ipc_ns'),
    ]
    print('pooled over iterations, us')
    for case in cases:
        print(f'\n== {case}')
        for name, pat, col in metrics:
            for c in conds:
                v = load(os.path.join(root, c, case, 'run_*', 'iter_*', pat), col)
                print(f'  {name:9s} {c:9s} n={len(v):7d}  p50 {pct(v, .5):8.1f}  p99 {pct(v, .99):8.1f}'
                      f'  p99.9 {pct(v, .999):8.1f}  max {max(v) if v else float("nan"):8.1f}')


if __name__ == '__main__':
    main()

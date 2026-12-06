#!/usr/bin/env python3
"""Charts of the serial / pooled subscriber wakeup comparison (PNG).

  python3 scripts/bench/plot_notify_parallel.py [--all DIR] [--few DIR] [--out DIR]

  --all   run_notify_parallel.bash output on every CPU (default results/notify_parallel)
  --few   the same on 4 CPUs (default results/notify_parallel_4cpu)
  --out   where the PNGs go (default <all>/charts)

Writes 1_last.png (e2e p99 of the subscriber that ran last, per fan-out),
2_notify.png (daemon time writing the eventfds of one publish, p50 and p99)
and 3_cdf.png (CDF of the last subscriber's e2e at S=4 and S=32, every CPU).
Needs matplotlib and a Japanese font (Noto Sans CJK JP).
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from compare_notify_parallel import load, pct  # noqa: E402

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib import font_manager as fm  # noqa: E402

for f in fm.findSystemFonts():
    if "NotoSansCJK-Regular" in f:
        fm.fontManager.addfont(f)
plt.rcParams.update({
    "font.family": "Noto Sans CJK JP", "font.size": 11, "axes.edgecolor": "#666666",
    "axes.labelcolor": "#191919", "xtick.color": "#666666", "ytick.color": "#666666",
    "text.color": "#191919", "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": "#e7e7e7", "grid.linewidth": 0.8, "axes.axisbelow": True,
    "figure.dpi": 150, "savefig.bbox": "tight", "legend.frameon": False})

MODES = [("serial", "#257de0", "直列（補助スレッドなし）"),
         ("pool1", "#f47230", "並列（補助スレッド 1）"),
         ("pool3", "#00b894", "並列（補助スレッド 3）")]
CASES = [4, 8, 16, 32]
REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
ap = argparse.ArgumentParser()
ap.add_argument("--all", default=os.path.join(REPO, "results", "notify_parallel"))
ap.add_argument("--few", default=os.path.join(REPO, "results", "notify_parallel_4cpu"))
ap.add_argument("--out", default=None)
ap.add_argument("--env", default="", help="environment label appended to the titles")
args = ap.parse_args()
OUT = args.out or os.path.join(args.all, "charts")
ENV = f"（{args.env}）" if args.env else ""
os.makedirs(OUT, exist_ok=True)

runs = [(args.all, "8 コア")]
if os.path.isdir(args.few):
    runs.append((args.few, "4 コア"))
data = {(root, m, s): load(os.path.join(root, m, f"s{s}")) for root, _ in runs
        for m, _, _ in MODES for s in CASES}


def bars(ax, root, key, q, title):
    x = np.arange(len(CASES))
    w = 0.26
    for j, (m, col, name) in enumerate(MODES):
        vs = [pct(data[(root, m, s)][key], q) for s in CASES]
        bs = ax.bar(x + (j - 1) * (w + 0.02), vs, w, color=col, label=name)
        for b, v in zip(bs, vs):
            ax.text(b.get_x() + b.get_width() / 2, v, f"{v:.0f}", ha="center", va="bottom",
                    fontsize=8.5)
    ax.set_xticks(x, [f"S={s}" for s in CASES])
    ax.set_title(title, loc="left", fontsize=12)
    ax.grid(axis="x", visible=False)


# 1: last subscriber's e2e p99, per fan-out and CPU count
fig, axes = plt.subplots(1, len(runs), figsize=(6.5 * len(runs), 4.6), sharey=True, squeeze=False)
for ax, (root, lab) in zip(axes[0], runs):
    bars(ax, root, "last", 0.99, lab)
axes[0][0].set_ylabel("µs（低いほど良い）")
h, l = axes[0][0].get_legend_handles_labels()
fig.legend(h, l, loc="upper center", ncol=3, bbox_to_anchor=(0.5, 1.06))
fig.suptitle(f"最後に起きた subscriber の e2e p99（publish〜コールバック）{ENV}", x=0.01, ha="left",
             y=1.13, fontsize=14)
fig.savefig(f"{OUT}/1_last.png")
plt.close(fig)

# 2: daemon notify time p50 / p99 against the fan-out (every CPU)
root = args.all
fig, axes = plt.subplots(1, 2, figsize=(13, 4.4), sharey=True)
for ax, (q, qn) in zip(axes, ((0.5, "p50"), (0.99, "p99"))):
    for m, col, name in MODES:
        vs = [pct(data[(root, m, s)]["notify"], q) for s in CASES]
        ax.plot(CASES, vs, color=col, lw=2, marker="o", ms=8, mec="white", mew=2, label=name)
        ax.text(CASES[-1] + 0.8, vs[-1], f"{vs[-1]:.0f}", va="center", fontsize=9)
    ax.set_xticks(CASES, [f"S={s}" for s in CASES])
    ax.set_xlim(2, 35)
    ax.set_title(f"通知にかかった時間 {qn}", loc="left", fontsize=12)
    ax.set_xlabel("1 トピックの subscriber 数")
axes[0].set_ylabel("µs")
axes[0].legend(loc="upper left")
fig.suptitle(f"デーモンが 1 回の publish で全 eventfd に書く時間（8 コア）{ENV}", x=0.01, ha="left", y=1.03, fontsize=14)
fig.savefig(f"{OUT}/2_notify.png")
plt.close(fig)

# 3: CDF of the last subscriber's e2e at S=4 and S=32 (every CPU)
fig, axes = plt.subplots(1, 2, figsize=(13, 4.4), sharey=True)
for ax, s in zip(axes, (4, 32)):
    for m, col, name in MODES:
        v = data[(root, m, s)]["last"]
        ax.plot(v, np.arange(1, len(v) + 1) / len(v), color=col, lw=2, label=name)
    ax.set_title(f"S={s}", loc="left", fontsize=12)
    ax.set_xlabel("最後に起きた subscriber の e2e（µs）")
axes[0].set_ylabel("累積割合")
axes[0].legend(loc="lower right")
fig.suptitle(f"最後に起きた subscriber の e2e の累積分布（8 コア、左ほど良い）{ENV}", x=0.01, ha="left",
             y=1.03, fontsize=14)
fig.savefig(f"{OUT}/3_cdf.png")
plt.close(fig)
print(f"wrote {OUT}")

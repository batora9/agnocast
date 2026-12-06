#!/usr/bin/env python3
"""Chart of run_cstate.bash: C-states allowed against held off (PNG).

  python3 scripts/bench/plot_cstate.py [--root DIR] [--out DIR]

  --root  run_cstate.bash output (default results/cstate)
  --out   where the PNG goes (default <root>/charts)

Writes cstate.png: per fan-out, the e2e p50 of every subscriber and the p99 of
the subscriber that ran last. Needs matplotlib and Noto Sans CJK JP.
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

MODES = [("cstate_on", "#257de0", "C ステートあり（既定）"),
         ("cstate_off", "#f47230", "C ステート禁止（POLL のみ）")]
CASES = [4, 8, 16, 32]
REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
ap = argparse.ArgumentParser()
ap.add_argument("--root", default=os.path.join(REPO, "results", "cstate"))
ap.add_argument("--out", default=None)
args = ap.parse_args()
OUT = args.out or os.path.join(args.root, "charts")
os.makedirs(OUT, exist_ok=True)
data = {(m, s): load(os.path.join(args.root, m, f"s{s}")) for m, _, _ in MODES for s in CASES}

fig, axes = plt.subplots(1, 2, figsize=(13, 4.6), sharey=True)
for ax, (key, q, title) in zip(axes, (("e2e", 0.5, "全 subscriber の e2e p50"),
                                      ("last", 0.99, "最後に起きた subscriber の e2e p99"))):
    x = np.arange(len(CASES))
    w = 0.38
    for j, (m, col, name) in enumerate(MODES):
        vs = [pct(data[(m, s)][key], q) for s in CASES]
        bs = ax.bar(x + (j - 0.5) * (w + 0.02), vs, w, color=col, label=name)
        for b, v in zip(bs, vs):
            ax.text(b.get_x() + b.get_width() / 2, v, f"{v:.0f}", ha="center", va="bottom",
                    fontsize=9)
    ax.set_xticks(x, [f"S={s}" for s in CASES])
    ax.set_title(title, loc="left", fontsize=12)
    ax.grid(axis="x", visible=False)
axes[0].set_ylabel("µs（低いほど良い）")
h, l = axes[0].get_legend_handles_labels()
fig.legend(h, l, loc="upper center", ncol=2, bbox_to_anchor=(0.5, 1.06))
fig.suptitle("C ステートの影響：e2e の約 100 µs はコアの起床待ちだった（8 コア、直列通知）",
             x=0.01, ha="left", y=1.13, fontsize=14)
fig.savefig(f"{OUT}/cstate.png")
plt.close(fig)
print(f"wrote {OUT}")

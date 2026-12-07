#!/usr/bin/env python3
"""Chart of run_cstate.bash: how the C-state limits compare (PNG).

  python3 scripts/bench/plot_cstate.py [--root DIR] [--out DIR] [--title TEXT]

  --root  run_cstate.bash output (default results/cstate_percore)
  --out   where the PNG goes (default <root>/charts)

Writes cstate.png: per fan-out and mode, the e2e p50 of every subscriber, the
p99 of the subscriber that ran last and, when the run recorded it, the package
power. Reads both the current modes (on, off_all, c1_all, off_rt, c1_rt) and
the first run's (cstate_on, cstate_off). Needs matplotlib and Noto Sans CJK JP.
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

# Fixed categorical order: a mode keeps its color whichever modes a run has.
KNOWN = [("on", "#257de0", "制限なし（既定）"),
         ("cstate_on", "#257de0", "制限なし（既定）"),
         ("off_all", "#f47230", "全 CPU を POLL"),
         ("cstate_off", "#f47230", "全 CPU を POLL"),
         ("c1_all", "#00b894", "全 CPU を C1 まで"),
         ("off_rt", "#f2a600", "RT の CPU だけ POLL"),
         ("c1_rt", "#ee7fac", "RT の CPU だけ C1 まで")]
CASES = [4, 8, 16, 32]
REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
ap = argparse.ArgumentParser()
ap.add_argument("--root", default=os.path.join(REPO, "results", "cstate_percore"))
ap.add_argument("--out", default=None)
ap.add_argument("--title", default="C ステートの制限のしかたによる違い（直列通知）")
args = ap.parse_args()
OUT = args.out or os.path.join(args.root, "charts")
os.makedirs(OUT, exist_ok=True)
modes = [k for k in KNOWN if os.path.isdir(os.path.join(args.root, k[0]))]
data = {(m, s): load(os.path.join(args.root, m, f"s{s}")) for m, _, _ in modes for s in CASES}


def watts(m, s):
    f = os.path.join(args.root, m, f"s{s}", "energy.txt")
    if not os.path.exists(f):
        return None
    v = open(f).readline().split()[-1]
    return None if v == "n/a" else float(v)


has_power = any(watts(m, s) is not None for m, _, _ in modes for s in CASES)
panels = [("e2e", 0.5, "全 subscriber の e2e p50（µs）"),
          ("last", 0.99, "最後に起きた subscriber の e2e p99（µs）")]
if has_power:
    panels.append(("power", None, "CPU パッケージの消費電力（W、実行全体の平均）"))

fig, axes = plt.subplots(len(panels), 1, figsize=(12, 3.6 * len(panels)), squeeze=False)
x = np.arange(len(CASES))
w = 0.8 / len(modes)
for ax, (key, q, title) in zip(axes[:, 0], panels):
    for j, (m, col, name) in enumerate(modes):
        if key == "power":
            vs = [watts(m, s) or 0.0 for s in CASES]
        else:
            vs = [pct(data[(m, s)][key], q) for s in CASES]
        bs = ax.bar(x + (j - (len(modes) - 1) / 2) * w, vs, w * 0.92, color=col, label=name)
        for b, v in zip(bs, vs):
            ax.text(b.get_x() + b.get_width() / 2, v, f"{v:.0f}", ha="center", va="bottom",
                    fontsize=8)
    ax.set_xticks(x, [f"S={s}" for s in CASES])
    ax.set_title(title, loc="left", fontsize=12)
    ax.grid(axis="x", visible=False)
h, l = axes[0][0].get_legend_handles_labels()
fig.legend(h, l, loc="upper center", ncol=min(len(modes), 5), bbox_to_anchor=(0.5, 1.03))
fig.suptitle(args.title, x=0.01, ha="left", y=1.07, fontsize=14)
fig.tight_layout()
fig.savefig(f"{OUT}/cstate.png")
plt.close(fig)
print(f"wrote {OUT}")

#!/usr/bin/env python3
"""Charts of the serial / per-thread connection comparison (PNG).

  python3 scripts/bench/plot_conn_parallel.py [--rt DIR] [--tail DIR] [--out DIR]

  --rt    run_conn_parallel.bash output (default results/conn_parallel)
  --tail  the 10-iteration re-run of paper_t10s4 and thr1_s2
          (default results/conn_parallel_tail)
  --out   where the PNGs go (default <rt>/charts)

Writes 1_publish.png (publish p50 / p99.9), 2_breakdown.png (client-side wait
against the daemon's lock wait), 3_cdf.png (publish CDF of thr8 and the
high-priority thread of thr4hi) and, if --tail exists, 4_tail.png (p99 /
p99.9 of every iteration). Needs matplotlib and a Japanese font (Noto Sans CJK JP).
"""
import argparse, sys, glob, csv, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from compare_conn_parallel import load, pct
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
for f in fm.findSystemFonts():
    if "NotoSansCJK-Regular" in f: fm.fontManager.addfont(f)
plt.rcParams.update({"font.family": "Noto Sans CJK JP", "font.size": 11,
  "axes.edgecolor": "#666666", "axes.labelcolor": "#191919", "xtick.color": "#666666",
  "ytick.color": "#666666", "text.color": "#191919", "axes.spines.top": False,
  "axes.spines.right": False, "axes.grid": True, "grid.color": "#e7e7e7", "grid.linewidth": 0.8,
  "axes.axisbelow": True, "figure.dpi": 150, "savefig.bbox": "tight", "legend.frameon": False})
SER, PAR = "#257de0", "#f47230"
REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
ap = argparse.ArgumentParser()
ap.add_argument("--rt", default=os.path.join(REPO, "results", "conn_parallel"))
ap.add_argument("--tail", default=os.path.join(REPO, "results", "conn_parallel_tail"))
ap.add_argument("--out", default=None)
args = ap.parse_args()
ROOT = args.rt
OUT = args.out or os.path.join(ROOT, "charts")
os.makedirs(OUT, exist_ok=True)
cases = [("paper_t10s4", None, "論文設定\n(10プロセス)"), ("thr1_s2", None, "1スレッド"),
         ("thr4_s2", None, "4スレッド"), ("thr8_s2", None, "8スレッド"),
         ("thr4hi_s2", {0}, "4スレッド中の\n高優先度スレッド")]
data = {}
for c, t, lab in cases:
    for m in ("serial", "perthread"):
        data[(c, m)] = load(os.path.join(ROOT, m, c), t)[0]

def bars(ax, key, q, title):
    import numpy as np
    x = np.arange(len(cases)); w = 0.38
    s = [pct(data[(c, "serial")][key], q) for c, _, _ in cases]
    p = [pct(data[(c, "perthread")][key], q) for c, _, _ in cases]
    b1 = ax.bar(x - w/2 - 0.01, s, w, color=SER, label="直列化（socket_mtx）")
    b2 = ax.bar(x + w/2 + 0.01, p, w, color=PAR, label="並列化（スレッドごとの接続）")
    for bs, vs in ((b1, s), (b2, p)):
        for b, v in zip(bs, vs):
            ax.text(b.get_x() + b.get_width()/2, v, f"{v:.0f}", ha="center", va="bottom", fontsize=8.5, color="#191919")
    ax.set_xticks(x, [l for _, _, l in cases], fontsize=9.5)
    ax.set_title(title, loc="left", fontsize=12)
    ax.grid(axis="x", visible=False)
    return b1, b2

# 1: publish p50 / p99.9
fig, axes = plt.subplots(1, 2, figsize=(13, 4.6), sharey=True)
bars(axes[0], "publish", 0.5, "publish レイテンシ p50")
bars(axes[1], "publish", 0.999, "publish レイテンシ p99.9")
axes[0].set_ylabel("µs（低いほど良い）")
h, l = axes[0].get_legend_handles_labels()
fig.legend(h, l, loc="upper center", ncol=2, bbox_to_anchor=(0.5, 1.06))
fig.suptitle("RT 計測：publish（loan〜最後の subscriber への通知）", x=0.01, ha="left", y=1.13, fontsize=14)
fig.savefig(f"{OUT}/1_publish.png"); plt.close(fig)

# 2: wait vs dlock p50 -> where the time goes
fig, axes = plt.subplots(1, 2, figsize=(13, 4.6), sharey=True)
bars(axes[0], "wait", 0.5, "クライアント側の待ち（送信前）p50")
bars(axes[1], "dlock", 0.5, "デーモン側のロック待ち p50")
axes[0].set_ylabel("µs")
h, l = axes[0].get_legend_handles_labels()
fig.legend(h, l, loc="upper center", ncol=2, bbox_to_anchor=(0.5, 1.06))
fig.suptitle("遅延の内訳：積み上がっていたのはクライアント側の socket_mtx 待ち", x=0.01, ha="left", y=1.13, fontsize=14)
fig.savefig(f"{OUT}/2_breakdown.png"); plt.close(fig)

# 3: CDF of publish, thr8 and thr4hi thread0
import numpy as np
fig, axes = plt.subplots(1, 2, figsize=(13, 4.4), sharey=True)
for ax, (c, t, lab) in zip(axes, [cases[3], cases[4]]):
    for m, col, name in (("serial", SER, "直列化"), ("perthread", PAR, "並列化")):
        v = data[(c, m)]["publish"]; y = np.arange(1, len(v)+1)/len(v)
        ax.plot(v, y, color=col, lw=2, label=name)
    ax.set_title(lab.replace("\n", ""), loc="left", fontsize=12)
    ax.set_xlabel("publish レイテンシ（µs）")
axes[0].set_ylabel("累積割合")
axes[0].legend(loc="lower right")
fig.suptitle("publish レイテンシの累積分布（左ほど良い）", x=0.01, ha="left", y=1.03, fontsize=14)
fig.savefig(f"{OUT}/3_cdf.png"); plt.close(fig)

# 4: tail re-measurement per iteration
TR = args.tail
if not os.path.isdir(TR):
    print(f"wrote {OUT} (no {TR}: skipped 4_tail.png)")
    sys.exit(0)
def per_iter(m, c, q):
    r = []
    for it in sorted(glob.glob(f"{TR}/{m}/{c}/iter_*")):
        v = sorted(int(x["publish_latency_ns"])/1e3 for f in glob.glob(it+"/publisher_*_latencies.csv") for x in csv.DictReader(open(f)))
        r.append(v[int(q*len(v))])
    return r
fig, axes = plt.subplots(1, 2, figsize=(13, 4.4))
rng = np.random.default_rng(1)
for ax, (q, qn) in zip(axes, ((0.99, "p99"), (0.999, "p99.9"))):
    for i, (c, lab) in enumerate((("paper_t10s4", "論文設定（10プロセス）"), ("thr1_s2", "1スレッド"))):
        for j, (m, col, name) in enumerate((("serial", SER, "直列化"), ("perthread", PAR, "並列化"))):
            v = per_iter(m, c, q); xpos = i*1.0 + (j-0.5)*0.36
            ax.scatter(xpos + rng.uniform(-0.06, 0.06, len(v)), v, s=46, color=col, edgecolor="white", linewidth=1.2, label=name if i == 0 else None, zorder=3)
            med = float(np.median(v))
            ax.hlines(med, xpos-0.13, xpos+0.13, color="#191919", lw=2, zorder=4)
            if j == 0: ax.text(xpos-0.16, med, f"{med:.0f}", va="center", ha="right", fontsize=9)
            else: ax.text(xpos+0.16, med, f"{med:.0f}", va="center", ha="left", fontsize=9)
    ax.set_xticks([0, 1], ["論文設定（10プロセス）", "1スレッド"])
    ax.set_xlim(-0.6, 1.6); ax.grid(axis="x", visible=False)
    ax.set_title(f"publish {qn}（1 点 = 1 回の計測、横線 = 中央値）", loc="left", fontsize=12)
    ax.set_ylabel("µs")
h, l = axes[0].get_legend_handles_labels()
fig.legend(h, l, loc="upper center", ncol=2, bbox_to_anchor=(0.5, 1.04))
fig.suptitle("再計測（10 回）：論文設定は差なし、1 スレッドは p99 に数 µs の上乗せの可能性", x=0.01, ha="left", y=1.1, fontsize=14)
fig.savefig(f"{OUT}/4_tail.png"); plt.close(fig)
print(f"wrote {OUT}")

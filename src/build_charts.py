"""P37 — charts: what landed per micro-batch, and what it was worth.

Reads outputs/stream_summary.json (written by src/merge.py) and
renders two charts into outputs/:
  batch_rows.png     — rows landed vs rows kept per batch (the gap is
                       the duplicates + quarantined rows, per batch)
  batch_revenue.png — clean gold revenue per batch (PKR)

Usage:  python3 src/build_charts.py   (after src/merge.py)
"""
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
OUTPUTS = ROOT / "outputs"
SUMMARY = OUTPUTS / "stream_summary.json"

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "axes.edgecolor": "#666666",
    "axes.labelcolor": "#222222",
    "xtick.color": "#222222",
    "ytick.color": "#222222",
})
BLUE = "#2563eb"
TEAL = "#0d9488"
GREY = "#9ca3af"
RED = "#dc2626"


def main():
    s = json.loads(SUMMARY.read_text())
    batches = s["batches"]
    labels = [b["batch_id"].replace("batch_", "B") for b in batches]
    dates = [b["arrival_date"][5:] for b in batches]
    x = np.arange(len(batches))
    landed = [b["rows_landed"] for b in batches]
    kept = [b["rows_new"] for b in batches]
    revenue = [r["revenue_pkr"] for r in s["revenue_per_batch"]]

    # ---- chart 1: rows landed vs rows kept ----
    fig, ax = plt.subplots(figsize=(9, 4.6))
    w = 0.38
    ax.bar(x - w / 2, landed, w, label="Rows landed (bronze)",
           color=BLUE)
    ax.bar(x + w / 2, kept, w, label="Rows kept (silver/gold)",
           color=TEAL)
    for i, (l, k) in enumerate(zip(landed, kept)):
        ax.text(i - w / 2, l + 1.5, str(l), ha="center", fontsize=9)
        ax.text(i + w / 2, k + 1.5, str(k), ha="center", fontsize=9)
        if l != k:
            ax.text(i, max(l, k) + 6, f"-{l - k}", ha="center",
                    fontsize=9, color=RED, fontweight="bold")
    ax.set_xticks(x)
    ax.set_xticklabels([f"{lab}\n{d}" for lab, d in zip(labels, dates)])
    ax.set_ylabel("Sale lines")
    ax.set_title("Rows landed vs rows kept, per micro-batch "
                 "(Beas Traders — SAMPLE, 2–7 Nov 2026)")
    ax.set_ylim(0, max(landed) + 12)
    ax.legend(frameon=False, loc="upper right")
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(OUTPUTS / "batch_rows.png", dpi=150)
    plt.close(fig)

    # ---- chart 2: revenue per batch ----
    fig, ax = plt.subplots(figsize=(9, 4.6))
    bars = ax.bar(x, revenue, 0.55, color=TEAL)
    for i, v in enumerate(revenue):
        ax.text(i, v + 12000, f"PKR {v:,.0f}", ha="center", fontsize=9)
    ax.set_xticks(x)
    ax.set_xticklabels([f"{lab}\n{d}" for lab, d in zip(labels, dates)])
    ax.set_ylabel("Revenue (PKR)")
    ax.set_title("Clean gold revenue per micro-batch "
                 "(Beas Traders — SAMPLE, 2–7 Nov 2026)")
    ax.set_ylim(0, max(revenue) * 1.18)
    ax.yaxis.set_major_formatter(
        plt.FuncFormatter(lambda v, _p: f"{v / 1000:,.0f}k"))
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(OUTPUTS / "batch_revenue.png", dpi=150)
    plt.close(fig)

    print(f"total landed {sum(landed)} rows, kept {sum(kept)} rows, "
          f"revenue PKR {sum(revenue):,.0f}")
    print(f"wrote {OUTPUTS / 'batch_rows.png'} and "
          f"{OUTPUTS / 'batch_revenue.png'}")


if __name__ == "__main__":
    main()

"""Draws docs/lag.png: messages waiting while things break, from results/lag_curves.json."""
import json
from pathlib import Path

import matplotlib.pyplot as plt

HERE = Path(__file__).parent
curves = json.loads((HERE.parent / "results" / "lag_curves.json").read_text())
SHOW = [
    ("Consumer killed after writing, before confirming", "Consumer killed, restarted after 5 s", "#1F4E79"),
    ("ClickHouse slowed to a tenth of a CPU for 10 s", "ClickHouse slowed for 10 s", "#C77700"),
    ("ClickHouse killed for 8 s", "ClickHouse killed for 8 s", "#2E7D32"),
]

fig, axes = plt.subplots(1, 3, figsize=(14, 4.2), dpi=150, sharey=True)
for ax, (key, title, colour) in zip(axes, SHOW):
    t = [p[0] for p in curves[key]]
    v = [p[1] / 1000 for p in curves[key]]
    ax.fill_between(t, v, color=colour, alpha=0.15)
    ax.plot(t, v, color=colour, linewidth=2.2)
    peak = max(range(len(v)), key=v.__getitem__)
    ax.annotate(f"{v[peak]:,.0f}k", (t[peak], v[peak]), textcoords="offset points", xytext=(0, 7),
                ha="center", fontsize=12, fontweight="bold", color=colour)
    ax.set_title(title, fontsize=13, fontweight="bold", loc="left", color="#333333")
    ax.set_xlabel("Seconds since traffic started", fontsize=11, color="#555555")
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", color="#E3E3E3", linewidth=0.8)
    ax.set_axisbelow(True)
axes[0].set_ylim(0, 1.15 * max(p[1] for key, _, _ in SHOW for p in curves[key]) / 1000)
axes[0].set_ylabel("Messages waiting (thousands)", fontsize=11, color="#555555")
fig.tight_layout()
fig.savefig(HERE / "lag.png", facecolor="white")
print("wrote docs/lag.png")

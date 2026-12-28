"""Draws docs/overview.png: how it is built (top) and what it found (bottom).

The numbers come from results/, so the picture cannot drift from the runs.
"""
import json
from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

HERE = Path(__file__).parent
RESULTS = HERE.parent / "results"
main = json.loads((RESULTS / "main_run.json").read_text())
fails = json.loads((RESULTS / "failures.json").read_text())["runs"]
final = json.loads((RESULTS / "finality.json").read_text())

assert main["exact_every_day"] and main["replay"]["replay_2"]["exact_every_day"]
lost = [-r["revenue_error_pct"] for r in fails["Same kill, but offsets confirmed before writing"]]
twice = main["replay"]["replay_2"]["live_total_error_pct"]

BUILD = [
    ("1  Stream", "3M made-up ad\nimpressions, true\nrevenue known"),
    ("2  Load", "write first, then\nconfirm; repeats\ncollapse"),
    ("3  Break", "kill it, slow it,\nsend copies, then\nreplay the gap"),
    ("4  Report", "hourly and daily\nrevenue, tested\nand rebuildable"),
]
FOUND = [
    ("Exact revenue", "to the cent after\nevery fault and\ntwo replays"),
    ("Order matters", f"confirming before\nwriting lost up to\n{max(lost):.1f}% of revenue"),
    ("Live totals drift", f"{main['live_total_error_pct']:.1f}% too high,\n{twice:.0f}% after two\nreplays"),
    ("Final at 28 h", "0.1% still missing;\nhalf that costs\n12 more hours"),
]
assert final["hours_until_under"]["0.1"] == 28 and final["hours_until_under"]["0.05"] == 40

BLUE, BLUE_BG = "#1F4E79", "#E8F0F8"
GREEN, GREEN_BG = "#2E7D32", "#E8F5E9"
GREY = "#555555"

fig, ax = plt.subplots(figsize=(14, 7.2), dpi=150)
ax.set_xlim(0, 14)
ax.set_ylim(0, 7.2)
ax.axis("off")

W, H, GAP, X0 = 2.9, 2.0, 0.55, 0.55


def box(x, y, title, body, edge, fill):
    ax.add_patch(FancyBboxPatch((x, y), W, H, boxstyle="round,pad=0.02,rounding_size=0.18",
                                linewidth=2, edgecolor=edge, facecolor=fill))
    ax.text(x + W / 2, y + H - 0.38, title, ha="center", va="center", fontsize=17, fontweight="bold", color=edge)
    ax.text(x + W / 2, y + (H - 0.55) / 2, body, ha="center", va="center",
            fontsize=14, color="#222222", linespacing=1.35)


ax.text(X0, 6.85, "How it is built", fontsize=19, fontweight="bold", color=GREY, va="center")
for i, (t, b) in enumerate(BUILD):
    x = X0 + i * (W + GAP)
    box(x, 4.5, t, b, BLUE, BLUE_BG)
    if i < len(BUILD) - 1:
        ax.add_patch(FancyArrowPatch((x + W + 0.05, 5.5), (x + W + GAP - 0.05, 5.5),
                                     arrowstyle="-|>", mutation_scale=22, linewidth=2.2, color=BLUE))

ax.text(X0, 3.75, "What it found", fontsize=19, fontweight="bold", color=GREY, va="center")
for i, (t, b) in enumerate(FOUND):
    box(X0 + i * (W + GAP), 1.4, t, b, GREEN, GREEN_BG)

ax.text(7, 0.75, "The true revenue is known before anything is sent, so every error is measured.",
        ha="center", va="center", fontsize=13, color=GREY, style="italic")

fig.savefig(HERE / "overview.png", bbox_inches="tight", facecolor="white")
print("wrote docs/overview.png")

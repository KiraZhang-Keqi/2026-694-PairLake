"""#52: histogram of task times in the join stage, results/tasks.csv -> results/chart.svg (standard library only).

    python experiments/skew/chart.py
"""
import csv
import statistics
from pathlib import Path

OUT = Path(__file__).resolve().parent / "results"
PANELS = (("by_sector", "Partitioned by sector"), ("size_aware", "Size-aware partitions"), ("salted", "Salted"))
W, LEFT, RIGHT, TOP, PANEL, GAP = 860, 60, 20, 64, 120, 46
INK, MUTED, GRID, BAR = "#121212", "#6f6e68", "#e3e2dc", "#1b365d"


def main():
    tasks = {k: [] for k, _ in PANELS}
    for r in csv.DictReader(open(OUT / "tasks.csv")):
        if r["strategy"] in tasks and int(r["run"]) > 0:
            tasks[r["strategy"]].append(float(r["task_s"]))
    x_max = int(max(map(max, tasks.values()))) + 1
    bins = {k: [sum(int(t) == b for t in v) for b in range(x_max)] for k, v in tasks.items()}
    y_max = max(map(max, bins.values()))
    plot_w, height = W - LEFT - RIGHT, TOP + len(PANELS) * (PANEL + GAP)
    x = lambda s: LEFT + plot_w * s / x_max
    step = 5 if y_max <= 25 else 10
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {height}" '
           'font-family="IBM Plex Sans, Helvetica, Arial, sans-serif" font-size="12" role="img" '
           'aria-label="Histogram of join task times per strategy">',
           f'<rect width="{W}" height="{height}" fill="#fff"/>',
           f'<text x="0" y="18" font-size="15" font-weight="700" fill="{INK}">How long the join tasks take, by strategy</text>',
           f'<text x="0" y="38" fill="{MUTED}">Number of tasks per 1-second bin, all timed runs; '
           'a long right tail means skew</text>']
    for i, (key, title) in enumerate(PANELS):
        base = TOP + i * (PANEL + GAP) + PANEL
        y = lambda n: base - (PANEL - 22) * n / y_max
        med, top = statistics.median(tasks[key]), max(tasks[key])
        out.append(f'<text x="{LEFT}" y="{base - PANEL + 8}" font-weight="700" fill="{INK}">{title}</text>')
        out.append(f'<text x="{W - RIGHT}" y="{base - PANEL + 8}" text-anchor="end" fill="{MUTED}">'
                   f'median {med:.1f} s · slowest {top:.1f} s · {len(tasks[key])} tasks</text>')
        for n in range(0, y_max + 1, step):
            out.append(f'<line x1="{LEFT}" y1="{y(n):.1f}" x2="{W - RIGHT}" y2="{y(n):.1f}" stroke="{GRID}"/>')
            out.append(f'<text x="{LEFT - 8}" y="{y(n) + 4:.1f}" text-anchor="end" fill="{MUTED}">{n}</text>')
        for b, n in enumerate(bins[key]):
            if n:
                out.append(f'<rect x="{x(b) + 1:.1f}" y="{y(n):.1f}" width="{plot_w / x_max - 2:.1f}" '
                           f'height="{base - y(n):.1f}" fill="{BAR}"><title>{n} tasks of {b}-{b + 1} s</title></rect>')
        out.append(f'<line x1="{x(med):.1f}" y1="{base - PANEL + 18}" x2="{x(med):.1f}" y2="{base}" stroke="#c98a00" '
                   'stroke-width="2" stroke-dasharray="4 3"/>')
        out.append(f'<line x1="{LEFT}" y1="{base}" x2="{W - RIGHT}" y2="{base}" stroke="{MUTED}"/>')
        for s in range(0, x_max + 1, 2):
            out.append(f'<text x="{x(s):.1f}" y="{base + 15}" text-anchor="middle" fill="{MUTED}">{s}</text>')
    out.append(f'<text x="{W - RIGHT}" y="{height - 4}" text-anchor="end" fill="{MUTED}">'
               'task time (s) · dashed line = median</text></svg>')
    (OUT / "chart.svg").write_text("\n".join(out) + "\n")


if __name__ == "__main__":
    main()

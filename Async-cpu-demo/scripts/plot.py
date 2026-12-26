#!/usr/bin/env python3
"""results*/k6-w<W>-r<R>.json 를 모아 두 PNG 를 생성:
   1. workers-vs-latency.png    — y축: latency (ms, log)
   2. workers-vs-throughput.png — y축: achieved RPS (req/s, 성공)
워크로드: cpu / mem / io / mixed (2x2 grid).
RPS 그룹은 라인스타일로 분리.
"""
import json
import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
WORKLOADS = ["cpu", "mem", "io", "mixed"]
PERCENTILES = ["p50", "p90", "p95", "p99"]
COLORS = {"p50": "#1f77b4", "p90": "#2ca02c", "p95": "#ff7f0e", "p99": "#d62728"}
MARKERS = {"p50": "o", "p90": "s", "p95": "^", "p99": "D"}
LINESTYLES = ["-", "--", ":", "-.", (0, (3, 1, 1, 1))]


def parse_duration(s):
    m = re.match(r"^(\d+)\s*(s|m|h)?$", str(s).strip())
    if not m:
        return 20.0
    n = int(m.group(1))
    return n * (60 if m.group(2) == "m" else 3600 if m.group(2) == "h" else 1)


# data[rps][workers][workload][metric] = list of values across runs
data = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: defaultdict(list))))

pattern = re.compile(r"k6-w(\d+)-r(\d+)\.json$")
result_files = sorted(ROOT.glob("results*/k6-w*-r*.json"))
if not result_files:
    sys.exit("no results*/k6-w*-r*.json")

for path in result_files:
    m = pattern.search(path.name)
    if not m:
        continue
    w = int(m.group(1))
    with open(path) as fh:
        d = json.load(fh)
    rps = int(d.get("rps") or 0)
    dur_s = parse_duration(d.get("duration", "20s"))
    for wl in WORKLOADS:
        sec = d.get(wl) or {}
        # latency percentiles
        for p in PERCENTILES:
            v = sec.get(p)
            if v is not None:
                data[rps][w][wl][p].append(v)
        # throughput (achieved): count × (1 - fail_rate) / duration
        cnt = sec.get("count")
        fr = sec.get("fail_rate")
        if cnt is not None and fr is not None and dur_s > 0:
            data[rps][w][wl]["throughput"].append(cnt * (1 - fr) / dur_s)
            data[rps][w][wl]["attempted"].append(cnt / dur_s)

rps_values = sorted(data.keys())
print(f"RPS groups: {rps_values}")
for rps in rps_values:
    runs = {w: len(data[rps][w]["cpu"].get("p50", [])) for w in sorted(data[rps].keys())}
    print(f"  RPS={rps}  workers/runs = {runs}")


def avg(rps, w, wl, metric):
    vs = data[rps][w][wl][metric]
    return statistics.fmean(vs) if vs else float("nan")


def render(metric_label, ylabel, ymetrics, scale, out_name, title_extra=""):
    """ymetrics: list of (metric_key, color, marker, label) tuples."""
    fig, axes = plt.subplots(2, 2, figsize=(14, 10), sharey=True)
    flat = axes.flatten()
    all_w = sorted({w for rps in rps_values for w in data[rps].keys()})
    for idx, wl in enumerate(WORKLOADS):
        ax = flat[idx]
        for ri, rps in enumerate(rps_values):
            workers = sorted(data[rps].keys())
            ls = LINESTYLES[ri % len(LINESTYLES)]
            for mk, color, marker, lbl in ymetrics:
                ys = [avg(rps, w, wl, mk) for w in workers]
                label = f"RPS={rps} {lbl}" if idx == len(WORKLOADS) - 1 else None
                ax.plot(
                    workers, ys,
                    marker=marker, color=color,
                    linestyle=ls, linewidth=1.6, markersize=6,
                    label=label,
                )
        if scale == "log":
            ax.set_yscale("log")
        ax.set_xticks(all_w)
        ax.grid(True, which="both", alpha=0.3)
        title = wl + ("_bound" if wl != "mixed" else " (mem+sum+fetch)")
        ax.set_title(title)
        if idx % 2 == 0:
            ax.set_ylabel(ylabel)
        if idx >= 2:
            ax.set_xlabel("WORKERS (Netty EventLoop count)")
        if idx == len(WORKLOADS) - 1:
            ax.legend(loc="best", framealpha=0.9, fontsize=8, ncol=len(rps_values))

    rps_label = " vs ".join(f"RPS={r}" for r in rps_values)
    fig.suptitle(
        f"{metric_label} vs worker count — {rps_label}\n"
        f"cpu(/sum) / mem(/mem) / io(/fetch) / mixed(/mixed), "
        f"Pod CPU limits=2, c5a.2xlarge amd64{title_extra}",
        fontsize=12,
    )
    fig.tight_layout()
    out = ROOT / "results" / out_name
    out.parent.mkdir(exist_ok=True)
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"wrote {out}")


# 1) Latency 그래프 (log scale, p50/p90/p95/p99)
render(
    metric_label="Per-workload latency",
    ylabel="latency (ms, log scale)",
    ymetrics=[
        ("p50", COLORS["p50"], MARKERS["p50"], "p50"),
        ("p90", COLORS["p90"], MARKERS["p90"], "p90"),
        ("p95", COLORS["p95"], MARKERS["p95"], "p95"),
        ("p99", COLORS["p99"], MARKERS["p99"], "p99"),
    ],
    scale="log",
    out_name="workers-vs-latency.png",
    title_extra=" — mean of N runs",
)

# 2) Throughput 그래프 (linear scale, achieved RPS)
render(
    metric_label="Achieved throughput",
    ylabel="throughput (successful req/s)",
    ymetrics=[
        ("throughput", "#2ca02c", "o", "achieved (200 OK)"),
        ("attempted",  "#7f7f7f", "x", "attempted (sent)"),
    ],
    scale="linear",
    out_name="workers-vs-throughput.png",
    title_extra=" — mean of N runs",
)

# 콘솔 표
for rps in rps_values:
    print(f"\n--- RPS={rps} (mean of N runs) ---")
    workers = sorted(data[rps].keys())
    header = f"{'W':>2}  " + "  ".join(
        f"{wl}.{m}".rjust(12) for wl in WORKLOADS for m in ("p99", "thrp")
    )
    print(header)
    for w in workers:
        cells = []
        for wl in WORKLOADS:
            for m in ("p99", "throughput"):
                v = avg(rps, w, wl, m)
                cells.append(f"{v:>12.1f}" if v == v else f"{'n/a':>12}")
        print(f"{w:>2}  " + "  ".join(cells))

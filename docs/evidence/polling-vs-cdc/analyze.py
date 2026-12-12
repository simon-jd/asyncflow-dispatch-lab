#!/usr/bin/env python3
"""Turn a complete set of accepted units into the tables in protocol.md."""

import argparse
import csv
import gzip
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

from matrix import LOADS, matrix

RATES = {"idle": "0.1", "r1": "1", "r10": "10", "r100": "100", "r1000": "1,000"}
POLL = ("B.safe", "C.safe", "D.safe")
COST = "CPUSecondsPer1000"


def summary(folder, outcome, revision, unit, load, rep):
    variant = outcome["variant"]
    status = outcome["status"]
    if status not in ("ok", "failed", "timeout"):
        raise ValueError(f"{folder}: unfinished trial")
    row = dict(unit=unit, revision=revision, load=load, round=rep, variant=variant,
               status=status, exit=outcome["exit"])
    try:
        trial = json.loads((folder / "trial.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        if status == "ok":
            raise
        return row
    if not isinstance(trial, dict):
        if status == "ok":
            raise ValueError(f"{folder}: missing trial summary")
        return row
    if trial.get("Smoke") or (trial.get("Load"), trial.get("Round"), trial.get("Variant")) != (load, rep, variant):
        raise ValueError(f"{folder}: wrong trial")
    for key in ("Kernel", "CPUs", "Go", "Plan", "StartUS", "EndUS"):
        row[key] = trial.get(key) or None
    # Keep failure messages and host-specific diagnostics in local logs.
    for key in ("Writes", "Fault", "Postgres", "Audit"):
        if trial.get(key):
            row.update(trial[key])
    res = trial.get("Resources") or {}
    for service, image in (res.get("Images") or {}).items():
        row[service + "Image"] = image
    if res.get("CPUUS") and (row.get(COST) is not None or status == "ok"):
        for service, cpu in res["CPUUS"].items():
            row[service + "CPUUS"] = cpu
        for key in ("TotalCPUUS", "DispatchCPUUS"):
            row[key] = res[key]
    if res.get("Samples"):
        row["PeakDispatchBytes"] = res["PeakDispatchBytes"]
        if variant == "E":
            for field in ("SlotBytes", "GroupLag"):
                row["Peak" + field] = max(s[field] for s in res["Samples"])
    if status == "ok":
        if trial["Failure"] or not trial["Audit"] or not trial["Postgres"] or not res.get("Samples"):
            raise ValueError(f"{folder}: incomplete successful record")
        with gzip.open(folder / "rows.csv.gz", "rt") as stream:
            row["AfterEnd"] = sum(int(r["instance_us"] or 0) > row["EndUS"]
                                  for r in csv.DictReader(stream))
    return row


def read_units(root):
    for unit, (load, rep, variants) in matrix():
        folder = root / unit
        meta = json.loads((folder / "manifest.json").read_text())
        if (meta["unit"], meta["load"], meta["round"], tuple(meta["variants"])) != (unit, load, rep, variants):
            raise ValueError(f"{unit}: inconsistent manifest")
        if tuple(o["variant"] for o in meta["outcomes"]) != variants:
            raise ValueError(f"{unit}: incomplete outcomes")
        for o in meta["outcomes"]:
            yield summary(folder / o["variant"], o, meta["revision"], unit, load, rep)


def complete(group):
    return len(group) == 3 and all(r["status"] == "ok" for r in group)


def lossless(group):
    return complete(group) and all(r["Missing"] == 0 and r["Delivered"] > 0 for r in group)


def values(group, key):
    return [r.get(key) if r["status"] == "ok" else None for r in group]


def eligible(group, target):
    return lossless(group) and all(r["P99US"] <= target * 1_000_000 and r.get(COST) is not None
                                   for r in group)


def decision(cells, target):
    candidates = [v for v in POLL if eligible(cells[v], target)]
    best = min(candidates, key=lambda v: median(values(cells[v], COST)), default=None)
    cdc = eligible(cells["E"], target)
    if not best or not cdc:
        return best, cdc, "Poll only" if best else "CDC only" if cdc else "Neither"
    p = values(cells[best], COST)
    e = values(cells["E"], COST)
    if median(p) < median(e) and sum(a < b for a, b in zip(p, e)) >= 2:
        return best, cdc, "Poll"
    if median(e) < median(p) and sum(a > b for a, b in zip(p, e)) >= 2:
        return best, cdc, "CDC"
    return best, cdc, "Mixed/tied"


def latency(cells):
    b, e = cells["B.safe"], cells["E"]
    if not (lossless(b) and lossless(e)):
        return None, None, "Ineligible"
    gaps = [abs(median(values(b, field)) - median(values(e, field))) for field in ("P50US", "P99US")]
    return *gaps, "Yes" if max(gaps) <= 500_000 else "No"


def fmt(x, divisor=1):
    return "—" if x is None else f"{x / divisor:,.6f}".rstrip("0").rstrip(".")


def series(nums, divisor=1):
    return " / ".join(fmt(n, divisor) for n in nums)


def costs(group):
    nums = values(group, COST)
    return f"{series(nums)} (**{fmt(median(nums))}**)"


def table(lines, header):
    lines += ["", "| " + header + " |", "|" + " --- |" * (header.count("|") + 1)]


def add(lines, *fields):
    lines.append("| " + " | ".join(map(str, fields)) + " |")


def report(rows):
    groups = defaultdict(lambda: defaultdict(list))
    for r in rows:
        groups[r["load"]][r["variant"]].append(r)
    lines = ["# Dispatch results", "",
             "Values separated by slashes follow rounds 1, 2 and 3. A dash means unavailable. "
             "See [all trial records](trials.csv) and [decision rules](../protocol.md).",
             "", "## CPU cost at each p99 target", "",
             "Costs are CPU seconds per 1,000 distinct instances, with the median in bold. "
             "Only eligible configurations have a cost here. Selection uses unrounded values. "
             "An only result describes feasibility, without a cost comparison."]
    table(lines, "p99 limit | Changes/s | Poller | Poll costs | CDC costs | Result")
    chart = {}
    for target in (5, 1):
        chart[target] = []
        for load, rate in RATES.items():
            cells = groups[load]
            best, cdc, result = decision(cells, target)
            chart[target].append(result)
            add(lines, f"{target} s", rate, best or "—", costs(cells[best]) if best else "—",
                costs(cells["E"]) if cdc else "—", result)
    lines += ["", "![Cost and eligibility at sampled rates](rates.svg)", ""]
    rates = list(RATES.values())
    for target, results in chart.items():
        changes = [f"{rates[i]}–{rates[i + 1]} ({a} → {b})"
                   for i, (a, b) in enumerate(zip(results, results[1:]))
                   if {a, b} == {"Poll", "CDC"}]
        lines.append(f"* Adjacent winner changes at {target} s (changes/s) — " +
                     (", ".join(changes) or "none") + ".")
    lines += ["", "## Five-second safe polling vs CDC", "",
              "Absolute gaps between medians of trial percentiles. Both gaps must be at most "
              "500 ms with all six trials successful and lossless. At 0.1/s each trial schedules "
              "only 30 changes, so p99 is the maximum for a complete trial."]
    table(lines, "Changes/s | p50 gap (ms) | p99 gap (ms) | Comparable")
    for load, rate in RATES.items():
        p50, p99, label = latency(groups[load])
        add(lines, rate, fmt(p50, 1000), fmt(p99, 1000), label)
    lines += ["", "## Cost of using a safe cursor", "",
              "Each delta is safe minus ID-only within the same round. CPU is in seconds per "
              "1,000 instances. Percentiles describe delivered IDs only. Missing counts are at audit."]
    table(lines, "Load | Poller | Missing ID-only | Missing safe | Δp50 (ms) | Δp99 (ms) | ΔCPU")
    for load in LOADS:
        for letter in "ABCD":
            cells = groups[load]
            if letter + ".safe" not in cells:
                continue
            n, s = cells[letter + ".naive"], cells[letter + ".safe"]
            def delta(key, divisor):
                pairs = zip(values(n, key), values(s, key))
                return series([b - a if None not in (a, b) else None for a, b in pairs], divisor)
            add(lines, load, letter, series(values(n, "Missing")), series(values(s, "Missing")),
                delta("P50US", 1000), delta("P99US", 1000), delta(COST, 1))
    lines += ["", "## All trials", "",
              "Failed and timed-out rounds keep their status. The CSV retains exit codes, available "
              "audit fields, plans, environment, resource counts and sampled peaks. Catch-up runs "
              "from the restart request until the last pre-restart key arrives. A missing key "
              "censors recovery. AfterEnd counts commits in the shutdown audit past the CPU window."]
    table(lines, "Load | Variant | Round | Status | Missing | Late >1 s | Late >5 s | p50 (ms) | p99 (ms) | CPU/1k | Catch-up (s) | AfterEnd")
    for r in rows:
        recovery = "censored" if r.get("MissingAtCatchup") else fmt(r.get("CatchupUS"), 1e6)
        add(lines, r["load"], r["variant"], r["round"], r["status"],
            *(fmt(r.get(k)) for k in ("Missing", "Late1s", "Late5s")),
            fmt(r.get("P50US"), 1000), fmt(r.get("P99US"), 1000), fmt(r.get(COST)),
            recovery, fmt(r.get("AfterEnd")))
    return "\n".join(lines) + "\n", chart


def plot(chart):
    colors = {"CDC": "#97dfcd", "Poll": "#a8caff", "Mixed/tied": "#ffe6a2",
              "Poll only": "#dae7ff", "CDC only": "#d1f3e8", "Neither": "#e1e5ec"}
    svg = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 850 222" role="img">',
           '<title>CPU cost winners and feasibility at sampled rates</title>',
           '<rect width="850" height="222" fill="#ffffff"/>',
           '<g font-family="sans-serif" font-size="16" fill="#152740" text-anchor="middle">',
           '<text x="425" y="28" font-weight="bold">CPU cost per 1,000 dispatches by arrival rate</text>',
           '<text x="75" y="62">p99 limit</text>']
    for i, rate in enumerate(RATES.values()):
        svg.append(f'<text x="{215+138*i}" y="62">{rate}/s</text>')
    for j, (target, labels) in enumerate(chart.items()):
        y = 75 + 56*j
        svg.append(f'<text x="75" y="{y+30}">≤ {target} s</text>')
        for i, label in enumerate(labels):
            x = 150 + 138*i
            svg.append(f'<rect x="{x}" y="{y}" width="130" height="48" rx="5" fill="{colors[label]}"/>')
            svg.append(f'<text x="{x+65}" y="{y+30}" font-weight="bold">{label}</text>')
    svg += ['<text x="425" y="208" font-size="14">Poll or CDC wins on cost. “Only” means just one path qualified. No interpolation.</text>',
            '</g></svg>']
    return "\n".join(svg) + "\n"


def export(root, output):
    rows = list(read_units(root))
    content, chart = report(rows)
    output.mkdir(parents=True, exist_ok=True)
    with (output / "trials.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, list(dict.fromkeys(k for row in rows for k in row)), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    (output / "results.md").write_text(content, encoding="utf-8")
    (output / "rates.svg").write_text(plot(chart), encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("units", type=Path, help="directory containing accepted unit directories")
    parser.add_argument("output", type=Path, help="destination for the public summaries")
    args = parser.parse_args()
    export(args.units, args.output)

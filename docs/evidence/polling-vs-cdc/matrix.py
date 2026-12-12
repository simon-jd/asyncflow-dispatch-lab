#!/usr/bin/env python3
"""List the frozen matrix or execute one unit in a fresh output directory."""

import argparse
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
LOADS = ("idle", "r1", "r10", "r100", "r1000", "burst", "reorder", "consumer", "connector")
COMMON = (("B.safe", "E", "C.safe"), ("B.naive", "C.naive"), ("D.naive", "D.safe"))


def matrix():
    for index, load in enumerate(LOADS):
        groups = COMMON
        if load in ("r1", "r100"):
            groups += (("A.naive",), ("A.safe",))
        elif load == "connector":
            groups = (("E",),)
        for rep in (1, 2, 3):
            order = groups if (index + rep) % 2 else [g[::-1] for g in reversed(groups)]
            for number, variants in enumerate(order, 1):
                yield f"{load}-{rep}-{number}", (load, rep, variants)


def run_one(dest, load, rep, variant, smoke):
    dest.mkdir()
    env = os.environ.copy()
    scratch = Path(env["LAB_DATA"]).resolve()
    env["LAB_DATA"] = str(scratch)
    cpus = env["LAB_CPUS"]
    command = ["scripts/with-stack"]
    if variant == "E":
        command.append("--cdc")
    # Limit the command inside the wrapper so stack cleanup still runs on timeout.
    timeout = 240 if smoke else 1350 if variant.startswith("A.") else 1080 if load == "connector" else 600
    command += ["timeout", "--foreground", "--kill-after=15s", str(timeout),
                "taskset", "-c", cpus, str(scratch / "trial"),
                "-dispatcher", str(scratch / "dispatch"), "-load", load,
                "-variant", variant, "-round", str(rep), "-out", str(dest)]
    if smoke:
        command.append("-smoke")
    with (dest / "stack.log").open("xb") as log:
        code = subprocess.run(command, cwd=ROOT, env=env, stdout=log, stderr=log).returncode
    # A killed driver can leave a partial summary. Keep it for diagnosis.
    status = "timeout" if code in (124, 137) else "failed"
    record = {}
    if code == 0:
        try:
            summary = json.loads((dest / "trial.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            summary = None
        if isinstance(summary, dict):
            record = summary
            audit = record.get("Audit")
            if record.get("Failure") == "" and isinstance(audit, dict) and audit:
                status = "ok"
    print(load, rep, variant, status, flush=True)
    return {"variant": variant, "exit": code, "status": status}, record


def smoke_check(dest, load, variant):
    outcome, r = run_one(dest, load, 1, variant, True)
    if outcome["status"] != "ok":
        raise SystemExit(f"smoke failed, see {dest}/stack.log")
    audit, pg, resources = r["Audit"], r["Postgres"], r["Resources"]
    assert r["Smoke"] and audit["Source"] == r["Writes"]["Scheduled"] == 260
    assert audit["Delivered"] + audit["Missing"] == audit["Source"]
    assert (dest / "rows.csv.gz").stat().st_size > 0
    assert resources["PeakDispatchBytes"] and resources["Samples"]
    assert resources["TotalCPUUS"] == sum(resources["CPUUS"].values()) > 0
    if variant == "E":
        assert pg["PollCalls"] == 0
        assert all(s["SlotBytes"] >= 0 and s["GroupLag"] >= 0 for s in resources["Samples"])
    else:
        assert pg["PollCalls"] and pg["PollRows"] >= audit["Delivered"]
        assert "Index Cond:" in r["Plan"] and pg["IndexEntries"] >= pg["PollRows"]
    if load == "reorder" and variant.endswith(".naive"):
        assert audit["Missing"] > 0
    else:
        assert audit["Missing"] == 0
    if load in ("consumer", "connector"):
        f = r["Fault"]
        assert f["StopUS"] <= f["DownUS"] < f["ResumeUS"] <= f["ReadyUS"]
        assert audit["CatchupUS"] is not None
    print("PASS functional smoke only", flush=True)


def run_unit(dest, key):
    load, rep, variants = dict(matrix())[key]
    dest.mkdir(parents=True, exist_ok=False)
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    meta = {"unit": key, "revision": revision, "load": load, "round": rep,
            "variants": variants, "outcomes": []}
    # An incomplete unit still has a manifest, including the trial last started.
    for variant in variants:
        meta["outcomes"].append({"variant": variant, "status": "started"})
        save(dest, meta)
        outcome, _ = run_one(dest / variant, load, rep, variant, False)
        meta["outcomes"][-1] = outcome
        save(dest, meta)
    # A recorded failure completes a trial. Do not select a faster replacement.
    return int(any(o["status"] != "ok" for o in meta["outcomes"]))


def save(dest, meta):
    pending = dest / "pending.json"
    pending.write_text(json.dumps(meta, indent=2) + "\n")
    pending.replace(dest / "manifest.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(required=True, dest="action")
    sub.add_parser("list")
    run = sub.add_parser("run")
    run.add_argument("unit", choices=dict(matrix()))
    run.add_argument("dest", type=Path)
    smoke = sub.add_parser("smoke")
    smoke.add_argument("load", choices=("reorder", "consumer", "connector"))
    smoke.add_argument("variant", choices=("C.safe", "C.naive", "E"))
    args = parser.parse_args()
    if args.action == "list":
        for key, (_, _, variants) in matrix():
            print(key, *variants)
    elif args.action == "smoke":
        if args.load == "connector" and args.variant != "E":
            parser.error("connector requires E")
        tmp = Path(tempfile.mkdtemp(prefix="smoke-", dir=os.environ["LAB_DATA"])).resolve()
        smoke_check(tmp / args.variant, args.load, args.variant)
        shutil.rmtree(tmp)
    else:
        return run_unit(args.dest.resolve(), args.unit)


if __name__ == "__main__":
    raise SystemExit(main())

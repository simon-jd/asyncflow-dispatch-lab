"""Synthetic data only. No measurement stack is needed."""

import csv
import gzip
import json
from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET

import analyze
from matrix import matrix


def group(costs, p99=1_000_000, p50=300_000):
    return [{"status": "ok", "Delivered": 1, "Missing": 0, "P99US": p99, "P50US": p50,
             analyze.COST: cost} for cost in costs]


class AnalysisTests(unittest.TestCase):
    def test_selection(self):
        cells = {key: group([2, 3, 7]) for key in analyze.POLL}
        cells["A.safe"] = cells["B.naive"] = group([0, 0, 0])
        cells["E"] = group([1, 2, 9])
        self.assertEqual(analyze.decision(cells, 1), ("B.safe", True, "CDC"))
        # CDC has the lower median but loses the matched vote.
        cells["E"] = group([2.5, 1, 8])
        self.assertEqual(analyze.decision(cells, 1)[2], "Mixed/tied")
        cells["B.safe"][0]["Missing"] = 1
        cells["C.safe"][1]["status"] = "timeout"
        cells["D.safe"][2]["P99US"] = 1_000_001
        self.assertEqual(analyze.decision(cells, 1), (None, True, "CDC only"))
        self.assertEqual(analyze.decision(cells, 5)[0], "D.safe")
        cells["E"][0]["status"] = "failed"
        self.assertEqual(analyze.decision(cells, 1)[2], "Neither")
        self.assertEqual(analyze.decision(cells, 5)[2], "Poll only")

    def test_comparable(self):
        cells = {"B.safe": group([1]*3), "E": group([2]*3, 1_500_000, 800_000)}
        self.assertEqual(analyze.latency(cells), (500_000, 500_000, "Yes"))
        cells["E"] = group([2]*3, 1_500_001)
        self.assertEqual(analyze.latency(cells)[2], "No")
        cells["B.safe"][1]["Missing"] = 1
        self.assertEqual(analyze.latency(cells)[2], "Ineligible")

    def test_full_export(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for key, (load, rep, variants) in matrix():
                folder = root / key
                outcomes = []
                for v in variants:
                    dest = folder / v
                    dest.mkdir(parents=True)
                    if load == "burst" and rep == 1 and v in ("B.safe", "E"):
                        code, status = (1, "failed") if v == "E" else (124, "timeout")
                        outcomes.append(dict(variant=v, status=status, exit=code))
                        (dest / "trial.json").write_text("{")
                        continue
                    outcomes.append(dict(variant=v, status="ok", exit=0))
                    audit = group([2 if v == "E" else 1])[0]
                    audit.update(Late1s=0, Late5s=0)
                    audit.pop("status")
                    sample = dict(SlotBytes=7, GroupLag=13)
                    res = dict(PeakDispatchBytes=10, Samples=[sample])
                    trial = dict(Load=load, Variant=v, Round=rep, Smoke=False, EndUS=10,
                                 Audit=audit, Postgres={"PollCalls": 0 if v == "E" else 1},
                                 Resources=res, Failure="")
                    (dest / "trial.json").write_text(json.dumps(trial))
                    with gzip.open(dest / "rows.csv.gz", "wt") as stream:
                        stream.write("change_id,source_us,instance_us\n1,5,11\n")
                meta = dict(unit=key, load=load, round=rep, variants=variants,
                            outcomes=outcomes, revision="synthetic")
                (folder / "manifest.json").write_text(json.dumps(meta))
            out = root / "output"
            analyze.export(root, out)
            ET.parse(out / "rates.svg")
            with (out / "trials.csv").open(newline="") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows), 183)
            self.assertEqual(rows[0]["AfterEnd"], "1")
            self.assertEqual(rows[1]["PeakGroupLag"], "13")
            self.assertEqual(rows[0]["PeakSlotBytes"], "")
            self.assertEqual({r["status"] for r in rows if not r["Missing"]}, {"timeout", "failed"})
            md = (out / "results.md").read_text()
            for s in ("| 5 s | 0.1 | B.safe |", "| Poll |", "| timeout |", "| failed |"):
                self.assertIn(s, md)


if __name__ == "__main__":
    unittest.main()

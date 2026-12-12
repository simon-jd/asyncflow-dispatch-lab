import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import matrix


class MatrixTests(unittest.TestCase):
    def test_counts_and_order(self):
        units = dict(matrix.matrix())
        self.assertEqual(len(units), 87)
        cells = set()
        count = 0
        for i, load in enumerate(matrix.LOADS):
            orders = []
            for rep in (1, 2, 3):
                order = []
                for key, (row, n, variants) in units.items():
                    if (row, n) != (load, rep):
                        continue
                    self.assertTrue(1 <= len(variants) <= 3)
                    if any(v.startswith("A.") for v in variants):
                        self.assertEqual(len(variants), 1)
                        self.assertIn(row, ("r1", "r100"))
                    order.extend(variants)
                self.assertEqual(len(order), len(set(order)))
                self.assertEqual(len(order), 1 if load == "connector" else 9 if load in ("r1", "r100") else 7)
                if load != "connector":
                    self.assertEqual(abs(order.index("B.safe") - order.index("E")), 1)
                    self.assertEqual(order.index("B.safe") < order.index("E"), bool((i + rep) % 2))
                count += len(order)
                cells.update((load, variant) for variant in order)
                orders.append(order)
            self.assertEqual(orders[0], orders[1][::-1])
            self.assertEqual(orders[0], orders[2])
        self.assertEqual((len(cells), count), (61, 183))

    def test_damaged_summaries_preserve_exit_codes_and_remaining_trials(self):
        partial = b'{"Load":"idle",'
        valid = b'{"Failure":"","Audit":{"Source":30}}'
        cases = (
            ((124, partial, "timeout"), (1, partial, "failed"), (0, valid, "ok")),
            ((137, partial, "timeout"), (0, partial, "failed"), (0, b'{"Load":"idle"}', "failed")),
            ((0, None, "failed"), (0, b"\xff", "failed"), (1, valid, "failed")),
        )
        for trials in cases:
            with self.subTest(trials=trials), tempfile.TemporaryDirectory() as tmp:
                dest = Path(tmp) / "attempt"
                expected = []
                results = {}
                for variant, (code, data, status) in zip(matrix.COMMON[0], trials):
                    expected.append({"variant": variant, "exit": code, "status": status})
                    results[variant] = code, data

                def stack(command, **kwargs):
                    out = Path(command[command.index("-out") + 1])
                    code, data = results[out.name]
                    if data is not None:
                        (out / "trial.json").write_bytes(data)
                    return subprocess.CompletedProcess(command, code)

                with patch.dict(os.environ, LAB_DATA=tmp, LAB_CPUS="0"), patch.object(matrix, "subprocess") as proc:
                    proc.check_output.return_value = "test-revision"
                    proc.run.side_effect = stack
                    self.assertEqual(matrix.run_unit(dest, "idle-1-1"), 1)
                outcomes = json.loads((dest / "manifest.json").read_text())["outcomes"]
                self.assertEqual(outcomes, expected)
                for variant, (_, data) in results.items():
                    if data is not None:
                        self.assertEqual((dest / variant / "trial.json").read_bytes(), data)

    def test_failure_is_recorded_and_destination_cannot_be_reused(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(matrix, "run_one") as run:
            dest = Path(tmp) / "attempt"
            run.side_effect = [({"status": status, "variant": variant}, {})
                               for status, variant in zip(("timeout", "failed", "ok"), matrix.COMMON[0])]
            self.assertEqual(matrix.run_unit(dest, "idle-1-1"), 1)
            outcomes = json.loads((dest / "manifest.json").read_text())["outcomes"]
            self.assertEqual([o["status"] for o in outcomes], ["timeout", "failed", "ok"])
            with self.assertRaises(FileExistsError):
                matrix.run_unit(dest, "idle-1-1")


if __name__ == "__main__":
    unittest.main()

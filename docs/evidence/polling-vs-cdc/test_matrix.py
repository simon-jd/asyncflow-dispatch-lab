import json
from pathlib import Path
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

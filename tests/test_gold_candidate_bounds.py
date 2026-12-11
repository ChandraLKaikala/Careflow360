"""Source-level checks for partition pruning (not a Spark performance benchmark)."""
import ast
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]

class GoldCandidateBounds(unittest.TestCase):
    def test_rank_only_eligible_encounters(self):
        tree = ast.parse((ROOT / "src/pipelines/03_gold.py").read_text(encoding="utf-8"))
        functions = {n.name: ast.unparse(n) for n in tree.body if isinstance(n, ast.FunctionDef)}
        self.assertLess(functions["latest_per_patient"].index("left_semi"), functions["latest_per_patient"].index("row_number"))
        self.assertEqual(functions["gold_patient_360"].count("eligible_keys=current_encounters"), 2)
        self.assertIn("eligible_keys=admitted", functions["gold_live_alerts"])
        self.assertIn("row_number()", functions["latest_per_patient"])

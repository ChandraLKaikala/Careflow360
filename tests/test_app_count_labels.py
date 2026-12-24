"""Execute the App count formatting contract offline without credentials."""
import ast
from pathlib import Path
from numbers import Number
import re
import unittest

import numpy as np
import pandas as pd

APP = Path(__file__).resolve().parents[1] / "extensions/app/src/app.py"

class CountLabels(unittest.TestCase):
    def test_null_and_invalid_counts_are_not_reported_as_zero(self):
        tree = ast.parse(APP.read_text(encoding="utf-8"))
        nodes = [item for item in tree.body
                 if isinstance(item, ast.FunctionDef) and item.name in {"patient_count", "count_label"}]
        scope = {"pd": pd, "re": re, "Number": Number}
        exec(compile(ast.Module(body=nodes, type_ignores=[]), "<count_label>", "exec"), scope)
        label = scope["count_label"]
        for value in (None, pd.NA, np.nan, np.inf, -1, 1.5, True, np.bool_(True), np.bool_(False), "invalid",
                      "+1", " 1", "1_000", "０", [1], 2**63, str(2**63)):
            with self.subTest(value=value):
                self.assertEqual(label(value), "Unavailable")
        self.assertEqual(label(0), "0")
        self.assertEqual(label(np.int64(0)), "0")
        self.assertEqual(label("0"), "0")
        self.assertEqual(label(1234), "1,234")
        self.assertEqual(label(2**63 - 1), "9,223,372,036,854,775,807")

if __name__ == "__main__":
    unittest.main()

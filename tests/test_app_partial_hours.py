"""Verify sparse chart grouping with the same pandas operations as the App."""
import ast
from pathlib import Path
import unittest

import pandas as pd


SOURCE = Path(__file__).resolve().parents[1] / "extensions/app/src/app.py"


class PartialHourCharts(unittest.TestCase):
    def test_sparse_groups_preserve_observed_zero_and_reject_ambiguous_rows(self):
        module = ast.parse(SOURCE.read_text(encoding="utf-8"))
        fn = next(node for node in module.body if isinstance(node, ast.FunctionDef) and node.name == "hourly_chart_groups")
        scope = {}
        exec(compile(ast.Module(body=[fn], type_ignores=[]), "app_hourly_chart_groups", "exec"), scope)
        chart_groups = scope[fn.name]
        data = pd.DataFrame({"event_hour": pd.to_datetime(["2026-12-01", "2026-12-02"]),
                             "source": ["first", "second"], "alerts": [0, 2]})
        result = chart_groups(data, "source", "alerts")
        self.assertEqual(result.iloc[0]["first"], 0)
        self.assertTrue(pd.isna(result.iloc[0]["second"]))
        self.assertIsNone(chart_groups(pd.concat([data, data]), "source", "alerts"))
        self.assertIsNone(chart_groups(data.assign(source=None), "source", "alerts"))
        self.assertIsNone(chart_groups(data.assign(event_hour=pd.NaT), "source", "alerts"))

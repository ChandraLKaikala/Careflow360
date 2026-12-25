import ast
from pathlib import Path
import unittest
import pandas as pd
import numpy as np
import re

class VitalAlignment(unittest.TestCase):
    def test_keyed_intake_prediction_matches_reordered_subset(self):
        source = Path(__file__).resolve().parents[1] / "scripts/evaluate_synthetic_triage.py"
        node = next(n for n in ast.parse(source.read_text(encoding="utf-8")).body if getattr(n,"name",None)=="match_vital_revisions")
        scope = {"pd": pd, "np": np, "re": re}
        exec(compile(ast.Module(body=[node],type_ignores=[]),"<match>","exec"),scope)
        match = scope["match_vital_revisions"]
        intake = pd.DataFrame({"patient_id": ["a", "b", "c"], "encounter_id": ["1", "2", "3"],
                               "event_ts": ["2026-01-01T06:00:00Z"] * 3})
        vitals = pd.DataFrame({
            "patient_id": ["c", "a", "c", "b", "b"], "encounter_id": ["3", "1", "3", "2", "2"],
            "event_ts": ["2026-01-01T07:00:00Z", "2026-01-01T08:00:00Z", "2026-01-01T02:30:00-05:00",
                         "2026-01-01T04:00:00Z", "2026-01-01T06:00:00Z"],
            "event_id": ["v1", "v2", "v3", "v4", "v5"],
        })
        paired = match(intake, vitals, pd.Series([1, 2, 5], index=[9, 8, 7]))
        self.assertEqual(dict(zip(paired.patient_id,paired._intake_prediction)),{"a":1,"c":5})
        self.assertEqual(paired.loc[paired.patient_id=="c","event_id"].iloc[0],"v3")
        with self.assertRaises(ValueError):
            match(intake,vitals,[1])
        with self.assertRaises(ValueError):
            match(intake,vitals.assign(event_id="duplicate"),[1,2,5])
        for field, value in (("event_id", "  "), ("patient_id", " c"),
                             ("event_ts", "2026-01-01T07:00:00"), ("event_ts", 3)):
            with self.subTest(field=field, value=value):
                bad = vitals.astype(object)
                bad.loc[0, field] = value
                with self.assertRaises(ValueError):
                    match(intake, bad, [1, 2, 5])

        for stamp in ("2026-01-01T05:00:00-00:60", "2026-01-01T07:00:00.0000001Z",
                      "2026-01-01T07:00:00+24:00", "2026-01-01T07Z"):
            for side in ("intake", "vital"):
                with self.subTest(stamp=stamp, side=side), self.assertRaises(ValueError):
                    match(intake.assign(event_ts=stamp) if side == "intake" else intake,
                          vitals.assign(event_ts=stamp) if side == "vital" else vitals, [1, 2, 5])
        for bad_label in (True, 0, 6, "2", 2.5, np.nan, None):
            with self.subTest(bad_label=bad_label), self.assertRaises(ValueError):
                match(intake, vitals, [1, bad_label, 5])

import ast
from pathlib import Path
import unittest
import pandas as pd

class VitalAlignment(unittest.TestCase):
    def test_keyed_intake_prediction_matches_reordered_subset(self):
        source = Path(__file__).resolve().parents[1] / "scripts/evaluate_synthetic_triage.py"
        node = next(n for n in ast.parse(source.read_text(encoding="utf-8")).body if getattr(n,"name",None)=="match_vital_revisions")
        scope = {}
        exec(compile(ast.Module(body=[node],type_ignores=[]),"<match>","exec"),scope)
        match = scope["match_vital_revisions"]
        intake = pd.DataFrame({"patient_id":["a","b","c"],"encounter_id":["1","2","3"]})
        vitals = pd.DataFrame({"patient_id":["c","a","c"],"encounter_id":["3","1","3"],"event_ts":[2,1,3],"event_id":["v1","v2","v3"]})
        paired = match(intake,vitals,[1,2,5])
        self.assertEqual(dict(zip(paired.patient_id,paired._intake_prediction)),{"a":1,"c":5})
        self.assertEqual(paired.loc[paired.patient_id=="c","event_id"].iloc[0],"v3")
        with self.assertRaises(ValueError):
            match(intake,vitals,[1])
        with self.assertRaises(ValueError):
            match(intake,vitals.assign(event_id="duplicate"),[1,2,5])

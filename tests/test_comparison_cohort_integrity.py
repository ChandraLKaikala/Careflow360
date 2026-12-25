import ast
from pathlib import Path
import unittest
import pandas as pd

class ComparisonCohort(unittest.TestCase):
    def test_encounter_identity_and_acuity_are_validated(self):
        path = Path(__file__).resolve().parents[1] / "src/notebooks/09_compare_free_edition_models.py"
        node = next(n for n in ast.parse(path.read_text(encoding="utf-8")).body if getattr(n,"name",None)=="validate_comparison_cohort")
        scope = {"pd":pd}
        exec(compile(ast.Module(body=[node],type_ignores=[]),"<cohort>","exec"),scope)
        check = scope["validate_comparison_cohort"]
        valid = pd.DataFrame({"patient_id":["a","a"],"encounter_id":["1","2"],"triage_acuity":[1,5]})
        self.assertEqual(check(valid).tolist(),[1,5])
        for frame in (valid.assign(encounter_id="1"),valid.assign(triage_acuity=1.5),
                      valid.assign(triage_acuity=6),valid.assign(patient_id=None)):
            with self.assertRaises(ValueError):
                check(frame)

    def test_blank_or_padded_identity_and_boolean_labels_are_rejected(self):
        path = Path(__file__).resolve().parents[1] / "src/notebooks/09_compare_free_edition_models.py"
        node = next(n for n in ast.parse(path.read_text()).body if getattr(n,"name",None)=="validate_comparison_cohort")
        scope = {"pd":pd}
        exec(compile(ast.Module(body=[node],type_ignores=[]),"<cohort>","exec"),scope)
        check = scope["validate_comparison_cohort"]
        for p,e,y in (("","1",1),(" a","1",1),("a","1 ",1),("a","1",True),("a","1","1"),(9,"1",1)):
            with self.subTest(patient=p, encounter=e, label=y), self.assertRaises(ValueError):
                check(pd.DataFrame({"patient_id":[p],"encounter_id":[e],"triage_acuity":[y]}))

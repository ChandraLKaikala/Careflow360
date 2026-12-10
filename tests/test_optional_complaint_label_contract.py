import pathlib
import unittest

class OptionalComplaintContract(unittest.TestCase):
    def test_preflight_and_bounded_label_allowlist(self):
        text = (pathlib.Path(__file__).resolve().parents[1] / "src/notebooks/11_classify_synthetic_complaints.py").read_text()
        self.assertLess(text.index("Ambiguous synthetic complaint keys"), text.index("ai_classify("))
        self.assertIn("HAVING chief_complaint_clean IS NULL OR COUNT(*) > 1", text)
        self.assertIn("SELECT DISTINCT chief_complaint_clean", text)
        self.assertIn("LIMIT 50", text)
        self.assertIn("s.label IN ('trauma','cardiac','respiratory','neurological','gastrointestinal','general')", text)

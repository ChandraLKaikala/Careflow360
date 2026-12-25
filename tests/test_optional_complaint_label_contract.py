import pathlib
import unittest

class OptionalComplaintContract(unittest.TestCase):
    def test_preflight_and_bounded_label_allowlist(self):
        text = (pathlib.Path(__file__).resolve().parents[1] / "src/notebooks/11_classify_synthetic_complaints.py").read_text(encoding="utf-8")
        self.assertLess(text.index("Ambiguous synthetic complaint keys"), text.index("ai_classify("))
        self.assertIn("HAVING chief_complaint_clean IS NULL OR COUNT(*) > 1", text)
        self.assertIn("SELECT DISTINCT chief_complaint_clean", text)
        self.assertIn("LIMIT 50", text)
        self.assertIn("s.label IN ('trauma','cardiac','respiratory','neurological','gastrointestinal','general')", text)

    def test_ambiguous_target_blocks_ai_before_merge(self):
        from types import SimpleNamespace

        file = pathlib.Path(__file__).resolve().parents[1] / "src/notebooks/11_classify_synthetic_complaints.py"
        calls = []

        def sql(query):
            calls.append(query)
            return SimpleNamespace(first=lambda: {"chief_complaint_clean": "duplicate"})

        widgets = SimpleNamespace(text=lambda *args: None,
                                  get=lambda key: {"catalog": "workspace", "gold_schema": "careflow360_gold", "silver_schema": "careflow360_silver"}[key])
        with self.assertRaisesRegex(RuntimeError, "Ambiguous synthetic complaint keys"):
            exec(compile(file.read_text(encoding="utf-8"), str(file), "exec"),
                 {"spark": SimpleNamespace(sql=sql), "dbutils": SimpleNamespace(widgets=widgets)})
        self.assertEqual(len(calls), 1)
        self.assertNotIn("ai_classify", calls[0])

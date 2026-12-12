"""Exercise optional preflight diagnostics with synthetic failure details."""
import ast
from pathlib import Path
from types import SimpleNamespace
import unittest


class PreflightPrivacyTests(unittest.TestCase):
    def test_preflight_does_not_query_identity_or_print_provider_errors(self):
        path = Path(__file__).resolve().parents[1] / "src/notebooks/00_preflight.py"
        statements = ast.parse(path.read_text(encoding="utf-8"))
        queries, output = [], []

        def sql(query):
            queries.append(query)
            return SimpleNamespace(first=lambda: {"c": "workspace", "u": "private-example.invalid"})

        def unavailable(*args, **kwargs):
            raise ImportError("private-example.invalid provider payload")

        scope = {"spark": SimpleNamespace(sql=sql, version="fixture"),
                 "print": lambda *parts: output.extend(map(str, parts)),
                 "__builtins__": {"__import__": unavailable, "Exception": Exception, "type": type, "str": str}}
        exec(compile(statements, str(path), "exec"), scope)
        self.assertEqual(queries, ["SELECT current_catalog() AS c"])
        self.assertIn("ImportError", " ".join(output))
        self.assertNotIn("private-example.invalid", " ".join(output))

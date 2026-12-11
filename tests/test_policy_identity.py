"""Offline policy identity checks preserve unrelated documents and CDF history."""
import ast
from pathlib import Path
from types import SimpleNamespace
import unittest

SOURCE = Path(__file__).resolve().parents[1] / "src/notebooks/05_create_policy_docs.py"

class PolicyIdentityTests(unittest.TestCase):
    def test_duplicate_colliding_or_retired_chunks_fail_before_merge(self):
        tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "verify_policy_chunk_identity")
        scope = {}
        exec(compile(ast.Module(body=[fn], type_ignores=[]), "<policy>", "exec"), scope)
        check = scope[fn.name]
        for responses, reason in (([{"chunk_id":"x"}], "ambiguous"),
                                  ([None, {"chunk_id":"x"}], "collides"),
                                  ([None, None, {"chunk_id":"x"}], "retirement"),
                                  ([None, None, None], None)):
            with self.subTest(reason=reason):
                values = iter(responses)
                dropped = []
                statements = []
                def sql(statement):
                    statements.append(statement)
                    return SimpleNamespace(first=lambda: next(values))
                spark = SimpleNamespace(sql=sql, catalog=SimpleNamespace(dropTempView=dropped.append))
                incoming = SimpleNamespace(createOrReplaceTempView=lambda _: None)
                if reason:
                    with self.assertRaisesRegex(RuntimeError, reason):
                        check(spark, "workspace.gold.policy_chunks", incoming)
                else:
                    check(spark, "workspace.gold.policy_chunks", incoming)
                self.assertEqual(dropped, ["_careflow_reviewed_policy_chunks"])
                self.assertTrue(all("MERGE" not in statement for statement in statements))

if __name__ == "__main__":
    unittest.main()

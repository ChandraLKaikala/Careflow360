"""Keep the review prompts grounded in the generated policy citation keys."""
import ast
import json
from pathlib import Path
import sqlite3
import unittest


ROOT = Path(__file__).resolve().parents[1]


class GeniePolicyGrounding(unittest.TestCase):
    def test_policy_source_identity_and_unknown_prompt(self):
        source = ROOT / "src/notebooks/05_create_policy_docs.py"
        tree = ast.parse(source.read_text(encoding="utf-8"))
        assignments = [node for node in tree.body if isinstance(node, ast.Assign)
                       and ast.unparse(node.targets[0]) in {"policies", "rows"}]
        chunking = next(node for node in tree.body if isinstance(node, ast.For)
                        and ast.unparse(node.iter) == "policies")
        scope = {}
        fixture = ast.Module(body=[*assignments, chunking], type_ignores=[])
        exec(compile(fixture, str(source), "exec"), scope)
        generated = [(document, title, policy_source)
                     for _, document, title, _, policy_source in scope["rows"]]
        text = (ROOT / "sql/genie_benchmarks.sql").read_text(encoding="utf-8")
        benchmarks = text.split("-- Policy citation source fixture", 1)[1]
        found, missing = [query.partition(";")[0].strip()
                          for query in benchmarks.split("-- Policy unavailable source fixture", 1)]
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE policy_chunks(document_id TEXT,title TEXT,source TEXT)")
            db.executemany("INSERT INTO policy_chunks VALUES(?,?,?)", generated)
            self.assertEqual(db.execute(found).fetchall(), [("POL-001", "ICU Capacity Escalation", "synthetic_demo_policy")])
            self.assertEqual(db.execute(missing).fetchall(), [])

    def test_versioned_instructions_require_citations_and_abstention(self):
        spec = json.loads((ROOT / "extensions/genie/careflow_space.json").read_text(encoding="utf-8"))
        instructions = " ".join(line for message in spec["instructions"]["text_instructions"]
                                for line in message["content"])
        self.assertIn("only summarize details supported by returned text", instructions)
        self.assertIn("Cite exact document_id, title, and source", instructions)
        self.assertIn("Omit policy citations when no matching row was found", instructions)
        self.assertIn("Decline diagnosis, treatment, personal medical advice", instructions)

    def test_policy_few_shot_query_returns_citation_fields_with_source_text(self):
        spec = json.loads((ROOT / "extensions/genie/careflow_space.json").read_text(encoding="utf-8"))
        matches = [query for item in spec["instructions"]["example_question_sqls"]
                   if "operations lead reviews" in " ".join(item["question"]).lower()
                   for query in item["sql"]]
        self.assertEqual(len(matches), 1)
        query = matches[0].replace("workspace.careflow360_gold.", "")
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE policy_chunks(chunk_id TEXT, document_id TEXT, title TEXT, source TEXT, text TEXT)")
            db.executemany("INSERT INTO policy_chunks VALUES(?, ?, ?, ?, ?)", [
                ("POL-001-c1", "POL-001", "ICU Capacity Escalation", "synthetic_demo_policy", "Grounded detail."),
                ("POL-002-c1", "POL-002", "Another synthetic policy", "synthetic_demo_policy", "Unrelated detail."),
            ])
            result = db.execute(query)
            self.assertEqual([column[0] for column in result.description], ["document_id", "title", "source", "text"])
            self.assertEqual(result.fetchall(), [("POL-001", "ICU Capacity Escalation", "synthetic_demo_policy", "Grounded detail.")])

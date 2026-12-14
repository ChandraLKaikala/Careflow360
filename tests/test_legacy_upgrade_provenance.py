"""The legacy planner preserves current model release lineage without workspace writes."""
import ast
import base64
import copy
import hashlib
from pathlib import Path
import re
from types import SimpleNamespace
import unittest

from test_live_job_upgrade_plan import old_tasks, paths

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / 'src/notebooks/08_upgrade_existing_daily_job.py'
MODEL = ROOT / 'src/notebooks/04_train_triage_model.py'
REVISION = hashlib.sha256(MODEL.read_bytes()).hexdigest()


def load(name):
    scope = {'copy': copy, 're': re, 'hashlib': hashlib, 'base64': base64,
             'PIPELINE_ID': 'dde7c33b-8715-4666-8f6b-ad2af0848966',
             'SCHEMA': 'careflow360', 'GOLD': 'careflow360_gold',
             'workspace': SimpleNamespace(ExportFormat=SimpleNamespace(SOURCE='SOURCE'))}
    node = next(node for node in ast.parse(NOTEBOOK.read_text()).body
                if isinstance(node, ast.FunctionDef) and node.name == name)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(NOTEBOOK), 'exec'), scope)
    return scope[name]


class LegacyUpgradeProvenance(unittest.TestCase):
    def test_plan_carries_exact_source_job_and_replay_identity(self):
        plan = load('make_plan')(old_tasks(), paths(), REVISION)
        tasks = {task['task_key']: task for task in plan}
        parameters = tasks['train_ml_model']['notebook_task']['base_parameters']
        self.assertEqual(parameters['model_code_revision'], REVISION)
        self.assertEqual(parameters['pipeline_schema'], 'careflow360')
        self.assertEqual(parameters['scoring_job_run_id'], '{{job.run_id}}')
        self.assertEqual(parameters['job_started_at_ms'], '{{job.start_time.timestamp_ms}}')
        self.assertEqual(parameters['replay_run_id'], '{{tasks.generate_daily_patients.values.run_id}}')
        self.assertEqual(tasks['validate_project']['notebook_task']['base_parameters']['allow_intake_backlog'],
                         '{{tasks.train_ml_model.values.intake_backlog}}')
        self.assertEqual(len(plan), 7)
        self.assertEqual(load('make_plan')(plan, paths(), REVISION), plan)

    def test_invalid_revision_cannot_become_a_plan(self):
        for revision in ('', 'interactive-unversioned', '0' * 64, 'A' * 64, 'a' * 63):
            with self.subTest(revision=revision), self.assertRaises(ValueError):
                load('make_plan')(old_tasks(), paths(), revision)

    def test_current_source_passes_markers_and_changed_bytes_fail_digest(self):
        def export(path, format):
            filename = Path(path).name + '.py'
            content = (ROOT / 'src/notebooks' / filename).read_bytes()
            if filename == MODEL.name and changed:
                content += b'\n'
            return SimpleNamespace(content=base64.b64encode(content).decode())
        client = SimpleNamespace(workspace=SimpleNamespace(
            get_status=lambda path: SimpleNamespace(object_type='FILE' if path.endswith('.py') else 'NOTEBOOK'),
            export=export))
        changed = False
        resolved = load('checked_notebooks')(client, '/Workspace/Users/test/Careflow360/src/notebooks', REVISION)
        self.assertEqual(len(resolved), 6)
        changed = True
        with self.assertRaisesRegex(RuntimeError, 'source digest'):
            load('checked_notebooks')(client, '/Workspace/Users/test/Careflow360/src/notebooks', REVISION)


if __name__ == '__main__':
    unittest.main(verbosity=2)

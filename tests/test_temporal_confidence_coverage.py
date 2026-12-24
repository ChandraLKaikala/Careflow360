import runpy
from pathlib import Path
import unittest


HELPER = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/submit_temporal_training_check.py"))["confidence_coverage"]


class TemporalConfidenceCoverage(unittest.TestCase):
    def test_fixed_thresholds_include_equality_and_preserve_empty_support(self):
        results = HELPER([4, 4, 2], [[.75, .25], [.4, .6], [.5, .5]], [4, 2])
        self.assertEqual([(x["encounters"], x["correct"]) for x in results],
                         [(3, 1), (3, 1), (1, 1), (0, 0)])
        self.assertEqual(results[2]["coverage"], 1 / 3)
        self.assertEqual(results[2]["confidence_minus_accuracy"], -.25)
        self.assertIsNone(results[3]["accuracy"])
        self.assertIsNone(results[3]["confidence_minus_accuracy"])

    def test_invalid_probability_rows_are_rejected(self):
        for probs in ([[.1, .1]], [[1.1, -.1]], [[float("nan"), .5]], [[.5], [.5]]):
            with self.subTest(probs=probs), self.assertRaises(ValueError):
                HELPER([1], probs, [1, 2])


class TemporalSourceGuarantees(unittest.TestCase):
    def setUp(self):
        self.source = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'scripts/submit_temporal_training_check.py'))

    def test_confidence_requires_numeric_triage_classes_and_probabilities(self):
        for labels, probabilities, classes in (
                ([True], [[.8, .2]], [1, 2]), ([1], [['.8', '.2']], [1, 2]),
                ([1], [[.8, .2]], [1, 8]), ([1], [[.8, .2]], [1, 2.5])):
            with self.subTest(classes=classes, labels=labels), self.assertRaises(ValueError):
                HELPER(labels, probabilities, classes)

    def test_full_shadow_inference_checks_the_same_returned_arrays(self):
        content = self.source['TEMPORAL_CHECK']
        self.assertIn('batch_outputs=(predicted, probs)', content)
        self.assertNotIn('future.triage_acuity.astype(', content)

    def test_submission_accepts_one_exact_run_identity_once(self):
        from unittest.mock import patch
        from contextlib import redirect_stdout
        import io
        import os
        import sys
        with patch.dict(os.environ, {'DATABRICKS_HOST': self.source['WORKSPACE']}), patch.object(
                sys, 'argv', ['check', '--workspace-folder','/Workspace/Users/example/archive/check']), patch('subprocess.run') as cli, patch(
                'subprocess.check_output', return_value='{"run_id":124}') as submit, redirect_stdout(io.StringIO()) as evidence:
            self.source['main']()
            self.assertIn('"run_id": 124', evidence.getvalue())
            self.assertEqual(cli.call_count, 2)
            submit.assert_called_once()

    def test_synthetic_temporal_notebook_keeps_gates_in_optimized_python(self):
        import ast
        content = self.source['TEMPORAL_CHECK']
        gates = [node for node in ast.walk(compile(content, '<shadow>', 'exec', ast.PyCF_ONLY_AST, optimize=2))
                 if isinstance(node, ast.Assert)]
        self.assertEqual(gates, [])

    def test_both_observation_and_ingest_use_the_readback_clock_upper_bound(self):
        frame = self.source['TEMPORAL_CHECK']
        self.assertIn('F.col("triage_ts") <= observed_through', frame)
        self.assertIn('F.col("_ingest_ts") <= observed_through', frame)

    def test_launcher_rejects_unbound_workspace_before_mutation(self):
        from unittest.mock import patch
        import os
        import sys
        with patch.dict(os.environ, {'DATABRICKS_HOST': 'https://foreign.cloud.databricks.com'}), patch.object(
                sys, 'argv', ['check', '--workspace-folder','/Workspace/Users/example/archive/check']), patch('subprocess.run') as cli:
            with self.assertRaisesRegex(ValueError, 'expected CareFlow workspace'):
                self.source['main']()
            cli.assert_not_called()

    def test_launcher_submit_acknowledgement_rejects_duplicate_run_identity(self):
        from unittest.mock import patch
        import os
        import sys
        with patch.dict(os.environ, {'DATABRICKS_HOST':'https://dbc-11dcf304-ed66.cloud.databricks.com'}), patch.object(
                sys, 'argv', ['check', '--workspace-folder','/Workspace/Users/example/archive/check']), patch('subprocess.run'), patch(
                'subprocess.check_output', return_value='{"run_id":1,"run_id":2}'):
            with self.assertRaisesRegex(RuntimeError, 'outcome uncertain'):
                self.source['main']()

    def test_private_validation_folder_rejects_padded_components_and_root_aliases(self):
        for path in ('/Workspace/Users/example/archive/ check', '/Workspace/Users/example /archive/check'):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.source['validation_folder'](path)

    def test_bounded_run_replay_inventory_rejects_pagination_and_duplicate_ids(self):
        from types import SimpleNamespace as NS
        class Page(list):
            token = 'another-page'
        check = self.source['complete_run_inventory']
        self.assertEqual(check([NS(info=NS(run_id='one')), NS(info=NS(run_id='two'))]), ('one', 'two'))
        for invalid in (Page([NS(info=NS(run_id='one'))]), [NS(info=NS(run_id='one'))] * 2,
                        [NS(info=NS(run_id=''))]):
            with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                check(invalid)

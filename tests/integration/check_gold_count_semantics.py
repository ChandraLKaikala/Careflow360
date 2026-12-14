"""Generated-data Spark regression for command-center count and null semantics.

Run explicitly with an installed PySpark runtime. No Delta, Databricks workspace,
provider data, catalog writes, or checkpoint operations are used.
"""
import ast
from pathlib import Path
import unittest

from pyspark.sql import SparkSession, functions as F


ROOT = Path(__file__).resolve().parents[2]


class CommandCenterCounts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]").appName("careflow-audit-counts")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "1")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        tree = ast.parse((ROOT / "src/pipelines/03_gold.py").read_text())
        function = next(node for node in tree.body if getattr(node, "name", None) == "gold_hospital_command_center")
        function.decorator_list = []
        scope = {"spark": cls.spark, "F": F}
        exec(compile(ast.Module(body=[function], type_ignores=[]), "gold_hospital_command_center", "exec"), scope)
        cls.aggregate = staticmethod(scope[function.name])

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def result(self, rows):
        frame = self.spark.createDataFrame(rows, "is_currently_admitted BOOLEAN,current_department STRING,latest_operational_alert_flag BOOLEAN,triage_acuity INT")
        frame.createOrReplaceTempView("gold_patient_360")
        return self.aggregate().first().asDict()

    def test_empty_census_has_zero_counts_and_unknown_average(self):
        result = self.result([])
        self.assertEqual([result[key] for key in ("active_patients", "ed_patients", "icu_patients", "operational_alert_patients")], [0, 0, 0, 0])
        self.assertIsNone(result["avg_triage_acuity_active"])
        self.assertIsNotNone(result["snapshot_ts"])

    def test_nonempty_counts_include_only_eligible_patients(self):
        result = self.result([(True, "Emergency", True, 2), (True, "ICU", False, 3),
                              (False, "ICU", True, 1), (True, None, None, 4)])
        self.assertEqual([result[key] for key in ("active_patients", "ed_patients", "icu_patients", "operational_alert_patients")], [3, 1, 1, 1])
        self.assertEqual(result["avg_triage_acuity_active"], 3.0)

    def test_inactive_census_keeps_average_unknown(self):
        result = self.result([(False, "Emergency", None, 3)])
        self.assertEqual(result["active_patients"], 0)
        self.assertEqual(result["operational_alert_patients"], 0)
        self.assertIsNone(result["avg_triage_acuity_active"])


if __name__ == "__main__":
    unittest.main(verbosity=2)

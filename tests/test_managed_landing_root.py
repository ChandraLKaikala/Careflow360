"""Physical receipt prefixes must belong to the exact managed Unity Catalog volume."""
from pathlib import Path
import runpy
from types import SimpleNamespace
import unittest

managed_root = runpy.run_path(str(Path(__file__).resolve().parents[1] /
                           "src/notebooks/careflow_support/landing.py"))["managed_root"]


class ManagedLandingRootTests(unittest.TestCase):
    def setUp(self):
        self.uid = "faba9876-0cab-42e3-86da-375901493000"
        self.key = "bucket.name/uc/volumes/" + self.uid
        self.info = SimpleNamespace(full_name="workspace.demo.landing", volume_type="MANAGED",
                                    volume_id=self.uid, storage_location="s3://" + self.key + "/")

    def read(self):
        def lookup(name):
            self.assertEqual(name, "workspace.demo.landing")
            return self.info

        client = SimpleNamespace(volumes=SimpleNamespace(read=lookup))
        return managed_root("workspace", "demo", "landing", client=client)

    def test_registered_managed_aws_volume_only(self):
        self.assertEqual(self.read(), self.key)
        self.info.volume_type = "EXTERNAL"
        self.assertIsNone(self.read())
        self.info.volume_type = "MANAGED"
        self.info.storage_location = ""
        self.assertIsNone(self.read())

    def test_reject_unverified_physical_location(self):
        for uri in ["s3://other/volumes/wrong", "s3://bucket/../volumes/" + self.uid,
                    "s3://bucket//volumes/" + self.uid, "s3://bucket'/volumes/" + self.uid]:
            with self.subTest(uri=uri), self.assertRaises(ValueError):
                self.info.storage_location = uri
                self.read()
        self.info.storage_location = "s3://" + self.key
        self.info.full_name = "other.demo.landing"
        with self.assertRaises(ValueError):
            self.read()

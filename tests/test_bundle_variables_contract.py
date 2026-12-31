"""Bundle variable / resource-shape contracts for `databricks bundle validate`.

Regression tests for the two errors the live Databricks Deployments panel
reported for this bundle:

1. "no value assigned to required variable `catalog`" — every variable in
   databricks.yml must carry a default, so `validate` never prompts for a
   value the UI does not supply. The catalog default is `workspace`, the
   live Free Edition catalog and the same default the sibling JohnSnow /
   Retail bundles use for their catalog variable.
2. "unknown field `description`" at resources.experiments.triage_experiment
   — the DAB experiments schema accepts `name` (and permissions), not a
   `description` field. The experiment's description must live in a YAML
   comment, never as a field.

A third test checks that every ${var.*} / ${resources.*} reference in the
bundle actually resolves to something defined, so a typo'd variable or a
renamed resource fails here instead of at `bundle validate` time.

Static YAML only: no Spark, no Databricks workspace, no notebooks executed.
"""

import pathlib
import re
import unittest

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]

# Built-in interpolation namespaces supplied by the bundle engine itself;
# they are not variables or resources defined in this repo.
BUILTIN_NAMESPACES = {"workspace", "bundle"}

VAR_REF = re.compile(r"\$\{var\.([A-Za-z0-9_]+)\}")
RESOURCE_REF = re.compile(
    r"\$\{resources\.([A-Za-z0-9_]+)\.([A-Za-z0-9_]+)(?:\.([A-Za-z0-9_.]+))?\}"
)


def load_bundle():
    return yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))


def load_resources():
    """All resources/*.yml files, merged by top-level resource type."""
    merged = {}
    for path in sorted((ROOT / "resources").glob("*.yml")):
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        for rtype, entries in (data.get("resources") or {}).items():
            merged.setdefault(rtype, {}).update(entries or {})
    return merged


def walk_strings(node):
    if isinstance(node, str):
        yield node
    elif isinstance(node, dict):
        for value in node.values():
            yield from walk_strings(value)
    elif isinstance(node, list):
        for item in node:
            yield from walk_strings(item)


class BundleVariablesTests(unittest.TestCase):
    def test_root_bundle_requires_fixed_cli(self):
        self.assertEqual(load_bundle()["bundle"]["databricks_cli_version"], ">= 1.32.0")

    def test_catalog_variable_has_default_workspace(self):
        bundle = load_bundle()
        variables = bundle["variables"]
        self.assertIn("catalog", variables)
        # Matches the live Free Edition catalog and the sibling JohnSnow /
        # Retail bundles (their target_catalog defaults to `workspace`).
        self.assertEqual(variables["catalog"].get("default"), "workspace")

    def test_every_bundle_variable_has_a_default(self):
        bundle = load_bundle()
        for name, spec in bundle["variables"].items():
            self.assertIn(
                "default", spec or {},
                f"variable {name!r} has no default; `databricks bundle "
                "validate` fails with 'no value assigned to required "
                f"variable `{name}`'",
            )

    def test_no_description_field_under_resources_experiments(self):
        for path in sorted((ROOT / "resources").glob("*.yml")):
            data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
            for exp_name, exp in (
                (data.get("resources") or {}).get("experiments") or {}
            ).items():
                self.assertNotIn(
                    "description", exp or {},
                    f"{path.name}: experiments.{exp_name} carries a "
                    "`description` field, which the DAB schema rejects "
                    "('unknown field `description`'). Keep the text as a "
                    "YAML comment, not a field.",
                )
                self.assertIn("name", exp or {})

    def test_bundle_variable_and_resource_references_resolve(self):
        bundle = load_bundle()
        defined_vars = set(bundle["variables"])
        resources = load_resources()

        var_refs = set()
        resource_refs = set()
        for path in [ROOT / "databricks.yml", *sorted((ROOT / "resources").glob("*.yml"))]:
            data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
            for text in walk_strings(data):
                var_refs.update(VAR_REF.findall(text))
                for match in RESOURCE_REF.finditer(text):
                    resource_refs.add((match.group(1), match.group(2)))

        missing_vars = var_refs - defined_vars
        self.assertEqual(
            missing_vars, set(),
            f"undefined ${{var.*}} references: {sorted(missing_vars)}",
        )
        missing_resources = {
            (rtype, name)
            for rtype, name in resource_refs
            if rtype not in BUILTIN_NAMESPACES
            and name not in resources.get(rtype, {})
        }
        self.assertEqual(
            missing_resources, set(),
            f"undefined ${{resources.*}} references: {sorted(missing_resources)}",
        )


if __name__ == "__main__":
    unittest.main()

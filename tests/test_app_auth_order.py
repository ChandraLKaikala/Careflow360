"""Verify trusted workspace validation runs before SDK initialization."""
import ast
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from test_app_dashboard_contract import HELPERS, warehouse_hostname


class AppAuthOrder(unittest.TestCase):
    def test_no_sdk_initialization_for_untrusted_workspace(self):
        tree = ast.parse(HELPERS.with_name("app.py").read_text(encoding="utf-8"))
        block = next(node for node in tree.body if isinstance(node, ast.Try))
        section = compile(ast.Module(body=[block], type_ignores=[]), "app_auth_setup", "exec")
        config = Mock()
        app_settings = Mock()
        st = Mock()
        st.stop.side_effect = RuntimeError("app stopped")
        scope = {"AppSettings": app_settings, "Config": config, "warehouse_hostname": warehouse_hostname,
                 "st": st, "LOG": Mock(), "os": SimpleNamespace(environ={"DATABRICKS_HOST": "https://outside.example"})}
        with self.assertRaisesRegex(RuntimeError, "app stopped"):
            exec(section, scope)
        config.assert_not_called()
        scope["os"].environ["DATABRICKS_HOST"] = "https://dbc-fake.cloud.databricks.com"
        exec(section, scope)
        config.assert_called_once_with(host="https://dbc-fake.cloud.databricks.com", auth_type="oauth-m2m")

"""Use the Databricks Apps port without relying on shell interpolation."""
import os

port = int(os.environ["DATABRICKS_APP_PORT"])
if not 1 <= port <= 65535:
    raise ValueError("Invalid Databricks Apps port")
bind = f"0.0.0.0:{port}"
workers = 1
timeout = 120

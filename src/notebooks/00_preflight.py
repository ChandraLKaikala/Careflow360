# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # CareFlow360 — Preflight
# MAGIC Run this first on serverless compute. It discovers your workspace catalog and checks core capabilities.

# COMMAND ----------

current_catalog = spark.sql("SELECT current_catalog() AS c").first()["c"]

print(f"Current catalog : {current_catalog}")
print("Split-schema DAB working schema: careflow360")
print(f"Split-schema DAB landing volume: /Volumes/{current_catalog}/careflow360/landing")
print("Bronze/Silver/Gold presentation schemas: careflow360_bronze, careflow360_silver, careflow360_gold")
print("The standalone unified quickstart instead uses careflow360_dev.")
print("Do not create a second Lakeflow pipeline when upgrading the existing workspace.")

# COMMAND ----------

print("Spark version:", spark.version)
try:
    from pyspark import pipelines as dp
    print("Lakeflow pyspark.pipelines API: AVAILABLE")
except Exception as exc:
    print("Lakeflow pyspark.pipelines API: only importable inside a pipeline or unavailable here")
    print(type(exc).__name__)

try:
    import mlflow
    print("MLflow version:", mlflow.__version__)
except Exception as exc:
    print("MLflow import failed:", type(exc).__name__)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Next
# MAGIC For the existing split-schema scheduled job, follow `docs/DATABRICKS_WORKSPACE_SYNC.md` and preview the already bound `ci` bundle plan before an approved deployment. Notebook 08 is a legacy updater for earlier task names; it is not the update path for the bound seven-task job. The separate `sql/00_setup.sql` is for the unified quickstart only; do not create its `careflow360_dev` schema as a substitute for the already deployed pipeline.

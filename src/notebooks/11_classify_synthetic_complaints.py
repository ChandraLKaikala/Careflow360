# Databricks notebook source
# MAGIC %md
# MAGIC Optional, manual AI enrichment for synthetic complaint categories.
# MAGIC The daily dashboard uses "unclassified" until this notebook succeeds.

import re

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("gold_schema", "careflow360_gold")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("gold_schema")
if not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", x) for x in (catalog,schema)):
    raise ValueError("Invalid catalog or schema")
table = f"{catalog}.{schema}.chief_complaint_categories"
# A duplicate target key would allow one classification to affect several rows.
if spark.sql(f"""
SELECT chief_complaint_clean FROM {table}
GROUP BY chief_complaint_clean
HAVING chief_complaint_clean IS NULL OR COUNT(*) > 1
LIMIT 1
""").first() is not None:
    raise RuntimeError("Ambiguous synthetic complaint keys; classification blocked")

spark.sql(f"""
MERGE INTO {table} t USING (
  SELECT chief_complaint_clean, ai_classify(chief_complaint_clean,
       array('trauma','cardiac','respiratory','neurological','gastrointestinal','general')) AS label
  FROM (SELECT DISTINCT chief_complaint_clean FROM {table} WHERE clinical_category='unclassified' AND length(trim(chief_complaint_clean)) > 0
        ORDER BY chief_complaint_clean LIMIT 50)
) s ON t.chief_complaint_clean=s.chief_complaint_clean
WHEN MATCHED AND t.clinical_category='unclassified' AND s.label IN ('trauma','cardiac','respiratory','neurological','gastrointestinal','general')
THEN UPDATE SET clinical_category=s.label
""")

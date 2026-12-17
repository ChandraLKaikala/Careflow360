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
allowed = {"trauma", "cardiac", "respiratory", "neurological", "gastrointestinal", "general"}
ambiguous = f"""
SELECT chief_complaint_clean FROM {table}
GROUP BY chief_complaint_clean
HAVING chief_complaint_clean IS NULL OR COUNT(*) > 1
"""
if spark.sql(f"{ambiguous} LIMIT 1").first() is not None:
    raise RuntimeError("Ambiguous synthetic complaint keys; classification blocked")

# Materialize one bounded inference result. MERGE must not reevaluate the AI function.
eligible = "clinical_category='unclassified' AND length(trim(chief_complaint_clean)) > 0"
attempts = spark.sql(f"""
  SELECT chief_complaint_clean, ai_classify(chief_complaint_clean,
       array('trauma','cardiac','respiratory','neurological','gastrointestinal','general')) AS label
  FROM (SELECT DISTINCT chief_complaint_clean FROM {table} WHERE {eligible}
        ORDER BY chief_complaint_clean LIMIT 50)
""").collect()
keys = {f"key{i}": row["chief_complaint_clean"] for i, row in enumerate(attempts)}
if len(keys) > 50 or len(set(keys.values())) != len(keys):
    raise RuntimeError("Invalid synthetic classification batch")

updated = 0
valid = [(i, row["label"]) for i, row in enumerate(attempts) if isinstance(row["label"], str) and row["label"] in allowed]
if valid:
    pairs = ", ".join(f"(:key{i}, :label{i})" for i, _ in valid)
    params = {f"key{i}": keys[f"key{i}"] for i, _ in valid}
    params.update({f"label{i}": label for i, label in valid})
    # Recheck target uniqueness in the mutation snapshot, after slow inference.
    receipt = spark.sql(f"""
MERGE INTO {table} t USING (
  SELECT v.chief_complaint_clean, v.label
  FROM (VALUES {pairs}) AS v(chief_complaint_clean, label)
  WHERE NOT EXISTS ({ambiguous})
) s ON t.chief_complaint_clean=s.chief_complaint_clean
WHEN MATCHED AND t.clinical_category='unclassified' AND s.label IN ('trauma','cardiac','respiratory','neurological','gastrointestinal','general')
THEN UPDATE SET clinical_category=s.label
""", args=params).first()
    metrics = receipt.asDict() if hasattr(receipt, "asDict") else receipt
    updated = metrics.get("num_updated_rows") if metrics is not None else None
    if type(updated) is not int or not 0 <= updated <= len(valid):
        raise RuntimeError("Missing or inconsistent complaint MERGE receipt; verify target before retry")

# This is a later observation, not an estimate of how many rows this writer changed.
selected = "chief_complaint_clean IN (" + ", ".join(f":{k}" for k in keys) + ")" if keys else "FALSE"
status = spark.sql(f"""
  SELECT (SELECT COUNT(*) FROM ({ambiguous}) AS conflicts) AS conflicts,
         COUNT(CASE WHEN {selected} THEN 1 END) AS observed,
         COUNT(CASE WHEN {selected} AND {eligible} THEN 1 END) AS unresolved,
         COUNT(CASE WHEN {selected} AND clinical_category IN
           ('trauma','cardiac','respiratory','neurological','gastrointestinal','general') THEN 1 END) AS classified,
         COUNT(CASE WHEN {eligible} THEN 1 END) AS backlog
  FROM {table}
""", args=keys).first()
if status["conflicts"] or status["observed"] != len(keys):
    raise RuntimeError("Ambiguous synthetic complaint keys or missing inputs after classification")
if status["classified"] + status["unresolved"] != len(keys) or status["classified"] < updated:
    raise RuntimeError("Inconsistent synthetic category evidence after classification")
classification_summary = {"attempted": len(keys), "updated": updated,
                          "unresolved": status["unresolved"], "backlog": status["backlog"]}
print("Synthetic complaint classification:", classification_summary)

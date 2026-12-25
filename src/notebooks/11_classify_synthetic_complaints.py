# Databricks notebook source
# MAGIC %md
# MAGIC Optional, manual AI enrichment for synthetic complaint categories.
# MAGIC The daily dashboard uses "unclassified" until this notebook succeeds.

import re

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("gold_schema", "careflow360_gold")
dbutils.widgets.text("silver_schema", "careflow360_silver")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("gold_schema")
silver = dbutils.widgets.get("silver_schema")
if not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", x) for x in (catalog, schema, silver)):
    raise ValueError("Invalid catalog or schema")
table = f"{catalog}.{schema}.chief_complaint_categories"
source_table = f"{catalog}.{silver}.chief_complaints"
verified = f"""
SELECT chief_complaint_clean FROM {source_table}
WHERE chief_complaint_clean = trim(chief_complaint_clean) AND length(chief_complaint_clean) > 0
GROUP BY chief_complaint_clean
HAVING count(*) = count(CASE WHEN source IN ('careflow360_synthetic', 'ed_intake') THEN 1 END)
"""
allowed = {"trauma", "cardiac", "respiratory", "neurological", "gastrointestinal", "general"}
ambiguous = f"""
SELECT chief_complaint_clean FROM {table}
GROUP BY chief_complaint_clean
HAVING chief_complaint_clean IS NULL OR COUNT(*) > 1
"""
if spark.sql(f"{ambiguous} LIMIT 1").first() is not None:
    raise RuntimeError("Ambiguous synthetic complaint keys; classification blocked")

# Materialize one bounded inference result. MERGE must not reevaluate the AI function.
canonical = "length(trim(chief_complaint_clean)) > 0"
eligible = f"clinical_category='unclassified' AND {canonical} AND chief_complaint_clean IN ({verified})"
attempts = spark.sql(f"""
  SELECT chief_complaint_clean, ai_classify(chief_complaint_clean,
       array('trauma','cardiac','respiratory','neurological','gastrointestinal','general')) AS label
  FROM (SELECT DISTINCT chief_complaint_clean FROM {table} WHERE {eligible}
        ORDER BY chief_complaint_clean LIMIT 50)
""").collect()
keys = {f"key{i}": row["chief_complaint_clean"] for i, row in enumerate(attempts)}
if (len(keys) > 50 or len(set(keys.values())) != len(keys)
        or any(not isinstance(value, str) or not value or value != value.strip() for value in keys.values())):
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
    AND v.chief_complaint_clean IN ({verified})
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
         COUNT(CASE WHEN {eligible} THEN 1 END) AS backlog,
         COUNT(CASE WHEN {selected} AND chief_complaint_clean NOT IN ({verified}) THEN 1 END) AS lost_provenance,
         COUNT(CASE WHEN clinical_category='unclassified' AND {canonical}
                     AND chief_complaint_clean NOT IN ({verified}) THEN 1 END) AS withheld_unverified
  FROM {table}
""", args=keys).first()
if status["conflicts"] or status["observed"] != len(keys):
    raise RuntimeError("Ambiguous synthetic complaint keys or missing inputs after classification")
if status["lost_provenance"]:
    raise RuntimeError("Synthetic complaint source provenance changed during classification")
if status["classified"] + status["unresolved"] != len(keys) or status["classified"] < updated:
    raise RuntimeError("Inconsistent synthetic category evidence after classification")
classification_summary = {"attempted": len(keys), "updated": updated,
                          "unresolved": status["unresolved"], "backlog": status["backlog"],
                          "withheld_unverified": status["withheld_unverified"]}
print("Synthetic complaint classification:", classification_summary)

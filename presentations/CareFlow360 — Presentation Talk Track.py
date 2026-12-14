# Databricks notebook source
# MAGIC %md
# MAGIC # Interview talk track

# COMMAND ----------

# MAGIC %md
# MAGIC ## 60-second explanation
# MAGIC
# MAGIC “I built CareFlow360 as a synthetic hospital operations lakehouse on Databricks. A run-scoped generator publishes immutable event batches and a manifest. Lakeflow ingests four event streams into Bronze, applies quality and deduplication rules in Silver, and builds five Gold operational views. A seven-task daily job also creates presentation views, scores a synthetic triage model, prepares policy chunks and reconciles the run. I used patient-group evaluation, exact source/model lineage and bounded scoring to make the ML path repeatable. I kept optional Genie, model comparisons and the Streamlit app outside the core workload. The main lessons were preserving checkpoint compatibility, defining patient versus encounter grains, and proving repairs with generated-data tests.”

# COMMAND ----------

# MAGIC %md
# MAGIC ## Decisions worth explaining
# MAGIC
# MAGIC | Decision | Reason and tradeoff |
# MAGIC | --- | --- |
# MAGIC | Immutable per-run manifests | A retry must reuse the same population and files; staging/publication evidence makes partial failure recoverable |
# MAGIC | Separate event and ingestion time | Late arrivals must not enter a historical training cutoff merely because their event date is old |
# MAGIC | Explicit grains | Patient 360 is per patient, predictions per encounter and training features per event; joins and counts must respect those differences |
# MAGIC | Retain legacy checkpoint state | A bounded-state optimization requires an isolated migration, not an in-place state-schema edit |
# MAGIC | Canonical intake plus patient-group holdout | Avoid within-run encounter duplication and patient leakage; synthetic labels still limit external validity |
# MAGIC | Small CPU Random Forest | Bounded fitting and batch scoring fit the intended Free Edition workload; replacement needs measured improvement |
# MAGIC | Exact artifact and source provenance | A metric from an in-memory candidate does not prove the registered artifact or promoted alias is equivalent |
# MAGIC | Independent consumer deployment | Dashboard, Genie and app credentials/bindings require their own review; bundle success does not publish or validate them |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Be precise about what was verified
# MAGIC
# MAGIC Quote measured local tests from the [validation report](../VALIDATION_REPORT.md), including the tested revision and environment. Do not present historical native runs as the current audit's execution, and do not call synthetic agreement clinical accuracy. The repository prepares policy chunks; it does not implement a complete RAG service. Lakebase, live model serving and real hospital feeds are outside the implemented core.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Questions to expect
# MAGIC
# MAGIC Explain how a partially published generator run resumes; why the legacy event-ID dedup state can grow; why a second encounter must retain its own prediction; how an incumbent comparison can overlap the incumbent's old training data; and why a failed downstream validation can coexist with already committed upstream Delta outputs.
# MAGIC
# MAGIC For a real hospital, source integration, privacy controls, clinical validation, prospective evaluation, access governance and operational reliability would require a separate approved design. They are not benefits proven by this synthetic portfolio.

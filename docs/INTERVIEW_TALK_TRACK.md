# Interview talk track

## 60-second explanation

“I built CareFlow360 as a synthetic hospital operations lakehouse on Databricks. A run-scoped generator publishes immutable event batches and a manifest. Lakeflow ingests four event streams into Bronze, applies quality and deduplication rules in Silver, and builds five Gold operational views. A seven-task daily job also creates presentation views, scores a synthetic triage model, prepares policy chunks and reconciles the run. I used patient-group evaluation, exact source/model lineage and bounded scoring to make the ML path repeatable. I kept optional Genie, model comparisons and the Streamlit app outside the core workload. The main lessons were preserving checkpoint compatibility, defining patient versus encounter grains, and proving repairs with generated-data tests.”

## Decisions worth explaining

| Decision | Reason and tradeoff |
| --- | --- |
| Immutable per-run manifests | A retry must reuse the same population and files; staging/publication evidence makes partial failure recoverable |
| Separate event and ingestion time | Late arrivals must not enter a historical training cutoff merely because their event date is old |
| Explicit grains | Patient 360 is per patient, predictions per encounter and training features per event; joins and counts must respect those differences |
| Retain legacy checkpoint state | A bounded-state optimization requires an isolated migration, not an in-place state-schema edit |
| Canonical intake plus patient-group holdout | Avoid within-run encounter duplication and patient leakage; synthetic labels still limit external validity |
| Small CPU Random Forest | Bounded fitting and batch scoring fit the intended Free Edition workload; replacement needs measured improvement |
| Exact artifact and source provenance | A metric from an in-memory candidate does not prove the registered artifact or promoted alias is equivalent |
| Independent consumer deployment | Dashboard, Genie and app credentials/bindings require their own review; bundle success does not publish or validate them |

## Be precise about what was verified

Quote measured local tests from the [validation report](../VALIDATION_REPORT.md), including the tested revision and environment. Do not present historical native runs as the current audit's execution, and do not call synthetic agreement clinical accuracy. The repository prepares policy chunks; it does not implement a complete RAG service. Lakebase, live model serving and real hospital feeds are outside the implemented core.

## Questions to expect

Explain how a partially published generator run resumes; why the legacy event-ID dedup state can grow; why a second encounter must retain its own prediction; how an incumbent comparison can overlap the incumbent's old training data; and why a failed downstream validation can coexist with already committed upstream Delta outputs.

For a real hospital, source integration, privacy controls, clinical validation, prospective evaluation, access governance and operational reliability would require a separate approved design. They are not benefits proven by this synthetic portfolio.

# Cross-project remediation ledger

The [remediation ledger](remediation-ledger.tsv) covers CareFlow360, DrugSafety360, and Retail AI. [GitHub issue #112](https://github.com/ChandraLKaikala/Careflow360/issues/112) is the discussion and live evidence log.

The December 12, 2026 import matched all 226 numbered entries from the available backlog upload against the issue. The issue adds three reported defects and 13 runtime checks, some of which overlap numbered requirements. One additional CI regression was tracked separately. The separate 1,000+ item source referenced in the master request was unavailable at import time. These 243 rows are the known subset.

Use the implementation status values `PENDING`, `IN_PROGRESS`, `FIXED`, `TESTED`, `CI_PASSED`, `MERGED`, `RUNTIME_VERIFIED`, `ALREADY_RESOLVED`, `DUPLICATE`, `INVALID_WITH_EVIDENCE`, and `EXTERNAL_BLOCKER`. Record regression tests, hosted checks, merge commits, and managed runtime evidence in their respective columns. For multi-repository items record evidence for every affected repository. Cite the source revision with line numbers. Leave evidence fields empty until independently verified. Prior claims remain available for review in the last column.

A completed implementation can still have runtime work. For example, evidence from generated Spark data and a provider-authorized Databricks run cover different stages. Keep elapsed-time, quota, and licensing gaps explicit until the required evidence exists. Use a new row only for a distinct finding and link any duplicate to its canonical row. Update the ledger within the corresponding PR when practical.

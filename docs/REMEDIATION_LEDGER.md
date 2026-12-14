# Cross-project remediation ledger

> **Archived backlog import:** the linked TSV files describe their recorded historical revisions and prior claims. The December 14 audit validates their structure and preserves them; it does not recertify every old external runtime claim. Current findings and coverage are in [FULL_REPOSITORY_AUDIT.md](../FULL_REPOSITORY_AUDIT.md) and [AUDIT_COVERAGE.csv](../AUDIT_COVERAGE.csv).

The [remediation ledger](remediation-ledger.tsv) covers CareFlow360, DrugSafety360, and Retail AI. [GitHub issue #112](https://github.com/ChandraLKaikala/Careflow360/issues/112) is the discussion and live evidence log.

The December 12, 2026 import matched all 226 numbered entries from the available backlog upload against the issue. The issue adds three reported defects and 13 runtime checks, some of which overlap numbered requirements. 19 additional defects are tracked separately. The separate 1,000+ item source referenced in the master request was unavailable. These 261 rows are the known subset.

## Protected integration evidence

The December 12, 2026 reconciliation verifies that all 45 previously `CI_PASSED` rows are now `MERGED`. The 45 rows reference 50 distinct feature PRs. GitHub reports each feature PR merged, and each exact reviewed head is reachable from the protected integration commit. The required job passed on each exact merged revision. Deployment jobs were skipped. Earlier runtime results remain tied to the revisions and surfaces they exercised.

| Repository | Protected integration | Exact main check |
| --- | --- | --- |
| CareFlow360 | [#164](https://github.com/ChandraLKaikala/Careflow360/pull/164) | [`e4ed986` static-validation](https://github.com/ChandraLKaikala/Careflow360/actions/runs/49004359969) |
| DrugSafety360 | [#124](https://github.com/ChandraLKaikala/JohnSnowDatabricks/pull/124) | [`1fdc8dd` validate](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/49005132886) |
| Retail AI | [#182](https://github.com/ChandraLKaikala/retail-ai-free-edition/pull/182) | [`5093535` validate](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/runs/49004336335) |

| Status | Rows |
| --- | ---: |
| Already resolved | 130 |
| Merged | 47 |
| Runtime verified | 36 |
| Pending | 41 |
| External blocker | 7 |
| **Total** | **261** |

## Source and review coverage

The available upload remains the 226-entry `Pasted text.txt`. GitHub issues and pull requests in the three repositories, the tracker and its comments, the ledger discussion, workspace attachments, and shared downloads were checked for a separate 1,000+ item backlog. The separate source still has no accessible file or link. A complete disposition requires that source and the open findings in the known subset.

The [tracked-file inventory](remediation-file-inventory.tsv) records each Git blob from the three integration snapshots above. Each entry includes the exact commit, blob ID, size, line extent, available Databricks source-cell ranges, syntax or format check applied, and matching ledger file citations. A ledger citation means that at least one task references the path. Semantic line coverage remains open unless a task record gives the exact reviewed range and evidence. SQL, Markdown, and other text-only entries were decoded and counted. Their syntax, behavior, and accuracy require focused review.

| Repository | Tracked files | Lines | Python, JSON, YAML, shell or TSV format checks | Databricks source cells |
| --- | ---: | ---: | ---: | ---: |
| CareFlow360 | 155 | 23,079 | 102 | 91 |
| DrugSafety360 | 93 | 14,632 | 62 | 58 |
| Retail AI | 102 | 15,391 | 76 | 129 |
| **Total** | **350** | **53,102** | **240** | **278** |

Refresh the inventory from explicit commits with `git ls-tree -r -z <commit>` and `git cat-file blob <object-id>`. Count UTF-8 lines from the committed bytes and record exact semantic review scope in the corresponding ledger rows. Preserve prior revision evidence when an inventory refresh changes a file's line numbering.

## Recording further work

Use the implementation status values `PENDING`, `IN_PROGRESS`, `FIXED`, `TESTED`, `CI_PASSED`, `MERGED`, `RUNTIME_VERIFIED`, `ALREADY_RESOLVED`, `DUPLICATE`, `INVALID_WITH_EVIDENCE`, and `EXTERNAL_BLOCKER`. Record regression tests, hosted checks, merge commits, and managed runtime evidence in their respective columns. For multi-repository items record evidence for every affected repository. Cite the source revision with line numbers. Leave evidence fields empty until independently verified. Prior claims remain available for review in the last column.

A completed implementation can still have runtime work. For example, evidence from generated Spark data and a provider-authorized Databricks run cover different stages. Keep elapsed-time, quota, and licensing gaps explicit until the required evidence exists. Use a new row only for a distinct finding and link any duplicate to its canonical row. Update the ledger within the corresponding PR when practical.

# Recover from a Free Edition compute interruption

Databricks can stop Free Edition compute after a fair-use quota is exhausted. The
published policy describes a daily reset and, in extreme cases, a longer monthly
limit. Existing data and settings are retained. Check the current
[Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

## Identify the failure

Record the UTC time, affected service, Jobs run or SQL statement ID, and the
reported HTTP status or service error code. Preserve the existing run history.
A successful read-only Jobs API response establishes authentication and
visibility. Verify SQL compute separately with one bounded `SELECT 1` on the
existing warehouse. The ability to run that query does not establish Jobs,
Lakeflow, or App availability. Distinguish an explicit compute quota response
from rate limiting, an authorization error, or a failed task.

Follow any Databricks retry guidance on rate-limited responses. When a compute
quota is exhausted, wait for the workspace reset indicated by the provider.
Repeatedly starting jobs or Apps spends shared capacity and can obscure the
original failed attempt.

## Recover the existing bound workload

1. Check the bound job's recent periodic, manual, and active runs. Compare the
   failed attempt's inputs with its durable manifest or publication evidence
   before choosing repair or letting the next scheduled run proceed.
2. Keep project recovery sequential. Verify completion before starting another
   workload and keep optional SQL, App, Lakeflow, and Genie checks separate.
3. Reuse bound resources and existing storage. Preserve job and pipeline IDs,
   checkpoints, committed inputs, table versions, and model aliases.
4. Verify the recovered invocation against independent readback of its terminal
   task state and published data. If completion is uncertain, inspect the
   original run before starting another.

| Project | Recovery evidence |
| --- | --- |
| CareFlow360 | Use the original run ID and its immutable landing manifest. Confirm the existing triggered pipeline's incremental status and verify Bronze, Silver, and Gold cohort coverage. See [CareFlow replay recovery](REPLAY_RECOVERY.md). |
| Retail AI | Confirm the last committed business dates, quality publication receipt, and exact AvailableNow invocation. Use the existing bounded catch-up and verified model release. See the [Retail CI/CD and recovery guide](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/main/docs/DATABRICKS_CI_CD.md). |
| DrugSafety360 | Keep the authorization-gated periodic schedule enabled. When provider permission is absent, verify the gate and excluded outcomes from Jobs metadata and use only the approved synthetic recovery path. See [synthetic publication](https://github.com/ChandraLKaikala/JohnSnowDatabricks/blob/main/docs/SYNTHETIC_PUBLICATION.md). |

Job status, workspace definitions, SQL availability, and runtime acceptance are
separate evidence. Record which stages recovered and which are still pending.

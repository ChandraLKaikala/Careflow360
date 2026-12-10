# Gold reconciliation and acceptance guards

Patient 360 limits vital and complaint ranking to the current triage encounter keys. Live alerts rank only admitted encounter keys. Semi joins remove whole irrelevant encounter partitions before the window, not individual events; ranking order and output contracts remain unchanged. Measure actual Spark scan/shuffle work and compare complete output multisets in an isolated pipeline before claiming performance improvements.

The migration verifier rejects invalid polling budgets, changed statement identities, incomplete inline results and malformed or inconsistent aggregate counts. These four evidence guards prevent accepting partial or unreliable comparison results. No checkpoint or live pipeline has been changed.

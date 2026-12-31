---
"@workflow/core": patch
---

Keep a live `run.getReadable()` read going through a short World outage: failed reconnects now wait between attempts instead of using up the reconnect limit within a fraction of a second

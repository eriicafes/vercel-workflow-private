---
'@workflow/world-postgres': patch
---

Stop reading run, step and hook payloads from Postgres when `resolveData: 'none'` drops them, so waiting on `run.returnValue` and listing runs or steps no longer transfer every input and output

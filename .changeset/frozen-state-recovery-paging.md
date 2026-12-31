---
"@workflow/core": patch
---

Stop reading the run's event log for a queued step once it holds the frozen state the step's input refers to, instead of reading every event of the run.

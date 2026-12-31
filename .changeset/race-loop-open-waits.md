---
'@workflow/core': patch
---

Speed up loops that leave many sleeps open, such as `Promise.race([step(), sleep()])`, by looking up each open sleep in the event log's index instead of scanning the log

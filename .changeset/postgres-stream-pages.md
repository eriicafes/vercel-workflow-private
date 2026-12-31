---
"@workflow/world-postgres": patch
---

Fix every stream reading as empty once metadata retention has deleted any run, and stop reads of long streams from scanning the whole runs table to check whether their run was deleted.

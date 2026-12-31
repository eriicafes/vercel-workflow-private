---
"@workflow/world-vercel": patch
---

Give `await run.returnValue` long polls their own connections. Eight or more of them in one process used to take every connection of the shared pool, and every other read then waited until one of those runs finished.

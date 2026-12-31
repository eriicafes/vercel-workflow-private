---
"@workflow/world-postgres": patch
---

Release the in-process lock of a stream after each live chunk notification, so a long-lived process no longer keeps one for every stream it ever followed

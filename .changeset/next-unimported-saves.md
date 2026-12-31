---
'@workflow/next': patch
---

Skip the full workflow rebuild that `next dev` ran on every second save of a file nothing imports, such as a test file next to a page, while nothing else has changed

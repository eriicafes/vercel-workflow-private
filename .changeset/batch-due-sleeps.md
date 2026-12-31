---
'@workflow/core': patch
---

Complete sleeps that come due together with batched event writes instead of one write each, on Worlds whose `createBatch` commits nothing behind a refused outcome (Vercel)

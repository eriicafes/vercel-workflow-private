---
'@workflow/core': patch
---

Read stream chunks of several megabytes, and long runs of tiny chunks, in time proportional to their size: decoding no longer copies everything buffered on every network read and after every chunk

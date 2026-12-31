---
"@workflow/world-postgres": patch
---

Read `steps.list` of an older run, and `runs.list` filtered by a workflow name or status whose runs are old, from an index instead of walking every newer row. Migration 0039 blocks reads and writes on the runs and steps tables while it builds the indexes; on a large database, build them first with `CREATE INDEX CONCURRENTLY`, as the migration file describes.

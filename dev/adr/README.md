# Architecture decision records

Each record explains one design decision: the context, the options, the choice and its consequences. Records use the [MADR](https://adr.github.io/madr/) format.

Name each file `nnnn-title.md`, with a four-digit number and a lowercase title, for example `0001-store-schedules-in-memory.md`.

Do not rewrite an accepted record. When a decision changes, add a new record and link it from the old one.

| Record | Decision |
| --- | --- |
| [0001](0001-keep-all-state-in-the-sql-database.md) | Keep all state in the SQL database of the application |
| [0002](0002-use-the-http-api-for-every-worker.md) | Use the HTTP API for every worker, also inside the application |
| [0003](0003-use-delivery-plugins-only-as-notifications.md) | Use delivery plugins only as notifications |
| [0004](0004-confirm-a-run-before-its-code-executes.md) | Confirm a run before its code executes, and let the task decide about repetition |
| [0005](0005-keep-a-waiting-parent-in-memory.md) | Keep a parent that waits for a child in the memory of its worker |
| [0006](0006-accept-five-runtime-dependencies.md) | Accept five runtime dependencies |
| [0007](0007-compare-the-priority-of-queues-first.md) | Compare the priority of queues before the priority of runs |
| [0008](0008-let-the-application-check-the-lease-of-a-run.md) | Let the application check the lease of a run |
| [0009](0009-save-checkpoints-with-the-run.md) | Save checkpoints with the run |

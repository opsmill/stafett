# Save checkpoints with the run

- Status: accepted
- Date: 2026-12-28

## Context

A task with the rule `retry` executes again from its first line. When it started something outside, such as a backup job, the next attempt must know the name of this job. `ctx.progress` cannot answer this question. The worker sends progress later, combines several calls, and does not wait for the server.

## Options

1. Let the task save the data in its own storage. A remote worker often has none.
2. Record each step of a task and skip the recorded steps in the next attempt. The code of every task must then be deterministic.
3. Save one JSON value with the run. The call returns after the server has saved it.

## Decision

Option 3: `await ctx.save_checkpoint(data)` and `ctx.checkpoint`. A checkpoint is part of a report, so it needs no new endpoint and also renews the lease. The table of runs has a new column, and the tables now have version 2.

## Consequences

- The author of the task decides what an attempt repeats.
- Each call replaces the previous checkpoint. A parent that starts a failed child again removes the checkpoint of the child, because its inputs can be different.
- Applications must call `stafett.storage.upgrade` in a new migration before they use this version.
- A server must be updated before its workers. An older server refuses a report with a checkpoint.

# Changelog

Towncrier writes this file from the files in `changelog/` when a version is released.

<!-- towncrier release notes start -->

## [Stafett - v0.1.0](https://github.com/opsmill/stafett/tree/v0.1.0) - 2026-12-29

### Added

- Check with `TaskApp.check_lease` that a request to the application comes from the worker that executes a run.
- Declare async tasks, start them from any application, and execute them in the application process or on a remote worker.
- Declare queues with a priority through `TaskApp.queue`. A worker of several queues receives the runs of the queue with the highest priority first, and logs the queues that it serves.
- Execute runs for a remote server inside your own program with `TaskApp.work`. The token can be a function, so a program can replace it while the worker runs.
- Save data for the next attempt of a run with `await ctx.save_checkpoint(...)`, and read it from `ctx.checkpoint`. If you installed Stafett from the repository before version 0.1.0, call `stafett.storage.upgrade` from a new migration, because the tables have a new version.
- Set `start_within` on `ctx.start` and `ctx.run`, so that a child fails when no worker starts it in time.
- Start a child run in the application's own transaction with `ctx.start(..., session=session)`, in a worker inside the application process.
- Start tasks from events and on schedules.
- Test tasks in memory with a controlled clock through `stafett.testing`.

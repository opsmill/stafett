# Implementation report: tasks, events and schedules

- Spec directory: `specs/001-task-event-library`
- Tasks: 39 of 39 completed
- How the phases ran: the Spec Kit phases were followed one by one in a single session. The `opsmill-implement` workflow command was not used, so no ledger exists.

## Test results

| Check | Environment | Result |
| --- | --- | --- |
| `uv run invoke check` (linters, types, all tests) | Python 3.13, SQLite, PostgreSQL, Redis | Passed, 333 tests, 94% of the code covered |
| `pytest` | Python 3.11, SQLite, PostgreSQL, Redis | Passed, 333 tests |

Not tested: Python 3.12 and 3.14, the CI workflow, and Vale, which is not installed in the session.

## Review findings

A separate agent reviewed the code without the reasoning of the author. It reproduced each finding with a script. All findings are fixed, except the two documented limits.

High severity, all fixed and tested:

- The worker inside the application stopped without a message after an interruption of the database.
- A value that JSON or UTF-8 cannot represent stopped the reports of a run, so its lease ended.
- An incorrect error sent by a remote worker made the run unreadable.
- A cancelled task that started a child in its `finally` block never ended.
- A parent that failed inside `asyncio.gather` changed the number of free slots of its worker.

Medium severity, fixed:

- Progress or logs that the server refused also lost the result of the run.
- A list of runs could read the whole table when the user was allowed to view few runs.
- One incorrect concurrency key blocked all triggers of the same event.
- An error in one schedule stopped the schedules after it.
- A finished schedule with a new time did not start again.
- Text with a NUL character caused an endless repetition on PostgreSQL.
- Pydantic models with aliases could not be read again. Secret types were saved as asterisks and are now refused.
- Events of tasks did not use the context model of the application.

Documented in `dev/knowledge/architecture.md`, not fixed:

- Server processes with old and new code must not run at the same time.
- A claim becomes slower with tens of thousands of waiting runs.

## Decisions to check

- Five runtime dependencies: `sqlalchemy`, `pydantic`, `starlette`, `httpx` and `cronsim`. See `dev/adr/0006-accept-five-runtime-dependencies.md`.
- The default for a lost worker is to fail the run, not to repeat it.
- A waiting parent stays in memory. Stafett does not replay workflows.
- The user API refuses every request until the application supplies an `authorize` function.
- The tests now run in parallel with `pytest-xdist`, a new development dependency.

## Next steps

1. Open a pull request and check the result of CI.
2. Install Redis in the CI workflow. The workflow does not install it, so the Redis tests are skipped where `redis-server` is missing.
3. Try Stafett in one OpsMill application.

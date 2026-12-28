# Research: First version of the Stafett task and event library

## R1. The in-process worker uses the HTTP API

- **Decision**: a worker always speaks HTTP. In the application process, httpx sends the requests to the ASGI application in memory, with an internal token that exists only in memory.
- **Rationale**: one protocol to test. A small deployment tests the same code as a large one. No socket is opened.
- **Alternatives**: a second implementation that calls the engine directly. It would be faster, but the two paths could behave differently.

## R2. Storage plugins are SQL databases

- **Decision**: the engine writes SQLAlchemy Core statements. A storage plugin supplies what differs between databases: how a write transaction starts, how a row is claimed, how a named lock is taken, how a duplicate is ignored.
- **Rationale**: the design document lists only SQL databases as storage, now and later. An interface with one method for each engine operation would have about 40 methods, each to be implemented again for each database.
- **Alternatives**: a repository interface that does not depend on SQL. Rejected, because a transaction shared with the application needs SQL anyway.

## R3. Write transactions on SQLite

- **Decision**: a write transaction starts with an update that changes no row. SQLite then takes its write lock before the first read. In the same process, an `asyncio.Lock` orders the writers.
- **Rationale**: without it, a transaction that reads before it writes can fail with "database is locked". The method works with the default transaction mode of the driver and with the `BEGIN` listeners that applications often add. Checked with aiosqlite 0.22.
- **Limit**: a transaction of the application that is open for longer than the busy timeout of the driver makes Stafett wait, then try again.
- **Alternatives**: `BEGIN IMMEDIATE` fails when the application already sends `BEGIN`.

## R4. Claiming a run on PostgreSQL

- **Decision**: `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1`. A run with a concurrency limit also needs a transaction advisory lock on its concurrency key, and the limit is counted again after the lock.
- **Rationale**: two servers that count at the same time would both find a free place.
- **Alternatives**: a table of counters. It needs repairs after each crash.

## R5. Delivery only wakes up waiting requests

- **Decision**: a delivery plugin has `ready(queue, run_id)` and `wait(queues, timeout)`. After `wait` returns, the server claims the next run from the database by priority. It also checks the database at a regular interval.
- **Rationale**: a lost message only causes a delay. Priorities, permissions and concurrency limits are applied in one place.
- **Alternatives**: the broker chooses the run. It would have to know priorities and limits, and lost messages would need a repair process.

## R6. The worker confirms a run before executing it

- **Decision**: the first report of an attempt is a confirmation. An attempt that expires without one returns to the queue.
- **Rationale**: when an answer to a waiting request is lost, the server believes that the worker has the run. With the default rule `fail`, a short network failure would fail a run that never started.

## R7. The parent stays in the memory of the worker

- **Decision**: `ctx.run` waits inside the coroutine. The slot is freed during the wait. The code of the parent runs again only after a failure.
- **Rationale**: the design document asks that a waiting parent uses no slot, and that a parent runs again after a failure. It does not ask to run it again after each child.
- **Consequence**: a parent that waits for days occupies memory in one worker and is recovered like any other run when this worker stops. A parent should therefore use `on_worker_lost="retry"` and put work with effects into children.
- **Alternatives**: end the parent and run it again after each child, as Temporal and DBOS do. It allows very long waits, but every parent must then be written to run many times.

## R8. Database migrations

- **Decision**: numbered migrations in Python inside the package, and a table that stores the version. `await storage.migrate()` applies them. `stafett.storage.upgrade(connection)` does the same with a synchronous connection, so an Alembic revision can call it.
- **Rationale**: the application keeps its own process, and Stafett does not depend on Alembic.

## R9. Time

- **Decision**: the server process supplies the time, from a clock that can be replaced.
- **Rationale**: tests control time without waiting. The cost is that server clocks must be synchronized. Leases of 45 seconds tolerate a difference of a few seconds.

## R10. Dependencies

| Dependency | Needed for | Why not the standard library |
| --- | --- | --- |
| SQLAlchemy | Sharing the application's engine and transaction | Required by APP-4 |
| Pydantic | Validating inputs and results | Required by the design document, already in FastAPI applications |
| Starlette | The ASGI application, its routes and its responses | Already in FastAPI applications |
| httpx | The worker's HTTP client, and the in-memory transport | `urllib` is synchronous |
| cronsim | Cron expressions with daylight saving time | Small, no dependencies. Checked for the change of time in Europe/Paris |

## R11. Specify the phases by hand

- **Decision**: the individual Spec Kit skills were followed in one session, instead of the `opsmill-auto` workflow.
- **Rationale**: the `specify` command is not installed in this environment, and each workflow phase starts a separate agent that would have to be given tool permissions in advance.

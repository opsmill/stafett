# Implementation Plan: First version of the Stafett task and event library

**Branch**: `claude/affectionate-edison-7gcgf8` | **Date**: 2026-12-27 | **Spec**: [spec.md](./spec.md)

## Summary

Stafett is one Python package with a server part and a worker part. The application mounts the server part and starts it in its own lifespan. The server stores every run, event, trigger and schedule in the application's SQL database. Workers ask for runs through an HTTP API, including the worker that runs inside the application process.

The main technical decisions, with their alternatives, are in [research.md](./research.md).

## Technical Context

**Language/Version**: Python 3.11 to 3.14

**Primary Dependencies**: SQLAlchemy (async), Pydantic, Starlette, httpx, cronsim. Optional: aiosqlite, asyncpg, redis

**Storage**: SQLite and PostgreSQL, in the application's database

**Testing**: pytest with a temporary PostgreSQL cluster and a temporary Redis server, started by the test fixtures

**Target Platform**: any platform that runs Python; the worker command is tested on Linux

**Project Type**: library, with an example application

**Performance Goals**: not known. The report contains a measurement, not a target

**Constraints**: a lost worker is handled within 60 seconds and a cancelled task stops within 10 seconds, with the default settings

**Scale/Scope**: tens to hundreds of runs per minute, a few server processes on PostgreSQL, one on SQLite

## Constitution Check

| Principle | Result | How the design follows it |
| --- | --- | --- |
| I. Library inside the application | Pass | `tasks.running()` starts the server part in the application's lifespan. Nothing starts at import |
| II. SQL holds the state | Pass | Delivery only wakes up a waiting request. The claim always reads the database |
| III. Repeated execution is explicit | Pass | `on_worker_lost` is `fail` by default. The attempt number is checked on every worker request |
| IV. Workers without database access | Pass | The in-process worker uses the same HTTP API through an in-memory transport |
| V. Failures are tested | Pass | The same tests run on SQLite and PostgreSQL. Recovery tests use an injected clock |
| VI. Small API, few dependencies | Pass, with a review | Five runtime dependencies are added. Each one is justified in research.md and in an ADR |

Checked again after the design phase: no violation.

## Architecture

```text
Application process                                      Worker process
┌──────────────────────────────────────────────┐         ┌───────────────────────┐
│ Application routes, users, permissions       │         │ Worker                │
│        │ Python API                          │         │  slots, leases,       │
│        ▼                                     │  HTTPS  │  progress and logs    │
│ TaskApp ──► Engine ◄── worker API  ◄─────────┼─────────┤                       │
│   │          │  ▲      user API              │         │ task functions        │
│   │          │  └── maintenance loops        │         │ resources             │
│   │          │      (leases, events,         │         └───────────────────────┘
│   │          │       schedules, retention)   │
│   │          ├──► Storage plugin ──► SQL     │
│   │          └──► Delivery plugin ─► (Redis) │
│   └─ in-process worker, through the same API │
└──────────────────────────────────────────────┘
```

### How a run is executed

1. `TaskApp.start` validates the inputs and inserts a run in state `pending`, in the application's transaction when it receives a session.
2. After the commit, the delivery plugin wakes up one waiting worker request.
3. The server claims the run: it sets the state to `running`, increases the attempt number and sets the lease.
4. The worker confirms the attempt. Only then does it execute the task function.
5. The worker sends a report every 5 seconds, and sooner when there is new progress. A report renews the lease, and its answer says whether the run must be cancelled.
6. The worker sends the outcome. The server saves it, ends the lease and inserts a library event in one transaction.

### Recovery

A maintenance loop runs every 5 seconds and searches for expired leases of 45 seconds, so recovery starts at most about 50 seconds after the last report. An attempt that is not confirmed within 10 seconds returns to the queue. For any other attempt, the `on_worker_lost` rule that was stored with the run applies. The same rule applies when a worker stops and returns a confirmed run.

A request to cancel has priority over every other rule: a run that must be cancelled never returns to the queue.

### Child runs

`ctx.run` creates or finds the child by the pair of parent and key, frees the execution slot of the parent, waits for the child and returns its result. The parent continues at once when the child ends, even when all slots are used again. A worker can therefore execute slightly more runs than its number of slots for a short time. In exchange, no parent can wait for a slot that another parent holds.

Runs that have a parent are given out before runs that have none, at equal priority. Work that has started therefore finishes before new work starts.

### Events and triggers

`publish` only inserts the event. A maintenance loop then reads new events, compares them with the triggers and inserts the runs. The pair of event and trigger is unique in the database, so an event that is processed twice starts one run. Errors in a trigger cannot break the transaction of the application.

## Project Structure

### Documentation (this feature)

```text
specs/001-task-event-library/
├── spec.md, plan.md, research.md, data-model.md, quickstart.md, tasks.md
├── contracts/python-api.md, contracts/http-api.md, contracts/plugins.md
├── checklists/requirements.md
└── critiques/
```

### Source Code (repository root)

```text
src/stafett/
├── __init__.py        public names
├── _app.py            TaskApp: declarations, configuration, Python API
├── _tasks.py          Task, input and result validation
├── _models.py         Run, Event, Schedule and the other records
├── _errors.py         exceptions
├── _rules.py          trigger conditions, input mappings, next time of a schedule
├── _engine.py         every state change of runs, events, triggers and schedules
├── _server.py         lifecycle, maintenance loops, waiting requests
├── _http.py           worker API and user API (Starlette)
├── _worker.py         worker: slots, leases, execution
├── _context.py        RunContext, which a task function receives
├── _cli.py            the `stafett worker` command
├── plugins.py         interfaces of the plugins, entry points
├── storage.py         SQLite and PostgreSQL storage, tables, migrations
├── delivery.py        database delivery
├── redis.py           Redis delivery (optional dependency)
├── auth.py            worker tokens
└── testing.py         TaskTester and the shared test suites of the plugins

tests/                 one module for each part, run on every database
examples/fleet/        example application, remote agent and its tests
```

### Locking

- A transaction that creates, repeats or cancels child runs locks the parent row first, then the children. A child that starts while its parent is cancelled is therefore either refused or found by the cancellation.
- Loops that search for work skip locked rows, change one record in each transaction, and continue after an error with the next record.
- The lock of a concurrency key is only tried, never waited for, so two servers cannot wait for each other.
- A due schedule is locked, its run is inserted and its next time is saved in one transaction. A second server finds the row locked or no longer due.

**Structure Decision**: one package with flat modules. The worker part does not import the storage modules, so a remote worker does not need a database driver.

## Phases

1. Declaration, storage, engine, HTTP API, worker and child runs (user stories 1 and 2).
2. Live updates, filters, cancellation, statistics (user story 3).
3. Events and triggers (user story 4), then schedules (user story 5).
4. Test tool and shared test suites (user story 6), Redis delivery.
5. Example application, documentation, review.

## Complexity Tracking

No violation to justify.

## Changes after the critique

The [critique](./critiques/critique-20261227.md) has 28 findings. This table records what was decided.

| Finding | Decision |
| --- | --- |
| E1, E16 | Accepted. A child runs again only when its own code raised an error, and only for a new attempt of the parent. The run stores `failure_reason` and `parent_attempt` |
| E2, E3, E4, E6, E7, E8, E13 | Accepted. The rules are now written in this plan and in data-model.md |
| E5 | Accepted. A token lists the events that it may publish, none by default. A worker can add context fields but not replace them |
| E9 | Accepted. The server refuses a child that needs a concurrency key of its own ancestor |
| E10 | Accepted. The in-process worker serves the queue `default` unless the application names others |
| E11 | Accepted. Both checks are in the contract and have tests |
| E12 | Documented: on SQLite, a long transaction of the application delays Stafett |
| E14, E15 | Accepted. A time counts as missed after 60 seconds, and `start_within` fails a run that no worker starts in time |
| E17 | Accepted. The server checks the connection and the token before each claim, and an unconfirmed lease lasts 10 seconds |
| E18 | Accepted in a simpler form: an event with an error is logged and tried again later, and the others continue |
| E19 | Accepted. Children continue when their parent fails, and cancelling a finished parent cancels them |
| E20, E21, E28 | Known limits, listed in the documentation |
| E22 | Accepted without numbered reports. A log line can appear twice after a network failure |
| E23, E24, E25 | Accepted |
| E26 | The lease is now 45 seconds. A longer interruption of the server is still treated as the loss of its workers |
| E27 | Accepted. The other plugin kinds are listed as out of scope |

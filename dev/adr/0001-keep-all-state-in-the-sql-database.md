# Keep all state in the SQL database of the application

- Status: accepted
- Date: 2026-12-27

## Context

An accepted run must not be lost when a process, a worker or a broker stops. Developers also need to start a run in the same transaction as a change to their own data.

## Options

1. Save everything in the SQL database of the application.
2. Save the state in the database, and the queue in Redis or NATS.
3. Use DBOS on the server and write a worker API around it.

## Decision

Option 1. The database is the only place that holds runs, attempts, events, triggers, schedules, logs and workers. Stafett writes its statements with SQLAlchemy Core and supports SQLite and PostgreSQL. A storage plugin supplies only what differs between databases: transactions, locks and insertion without duplicates.

With option 2, a run could exist in one system and not in the other. Option 3 needs two places to track work, because the work of remote agents would not be a DBOS workflow.

## Consequences

- A run and a change to the application's data can share a transaction.
- Each start, claim, report and result is a database transaction, which limits the number of runs per second.
- A database that is not a SQL database is not possible without a new design.
- SQLite supports one server process only.
- Stafett creates its own tables. An application can call `stafett.storage.upgrade` from its own migration tool.

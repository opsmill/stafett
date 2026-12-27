# Stafett Constitution

## Core Principles

### I. The database holds the state of every run

The SQL database is the only record of runs, attempts, events, triggers and schedules.

- An accepted run MUST be in the database before the caller receives its identifier.
- Every other component (delivery, live updates, caches) MUST carry identifiers only, and MUST be
  replaceable or removable without losing a run.
- A change of state MUST happen in one database transaction that checks the state it replaces.

Rationale: an operator can recover from any failure by reading one system.

### II. Guarantees are explicit and honest

Code can execute more than once, because a worker can stop after it acts and before it reports.

- The documentation MUST state "at least once" for accepted runs, and MUST NOT promise "exactly once"
  for the code of a task.
- Each task MUST have a rule for a lost worker. The default MUST be to fail, not to run again.
- The server MUST refuse a report from an attempt whose lease has ended.
- A child run that succeeded MUST NOT execute again when its parent runs again.

Rationale: repeating a device write or a migration can cause damage.

### III. The library is a guest in the application

Stafett runs inside the process, the database and the permission model of another application.

- Users MUST NOT have to deploy a separate orchestration service.
- Importing Stafett MUST NOT configure logging, install signal handlers or start an event loop.
- Stafett MUST NOT have user accounts. The application decides who can start, view and cancel runs,
  and access MUST be refused when the application has not supplied that decision.
- Tables MUST use a prefix or a schema that the application selects.
- Starting a run and publishing an event MUST be possible in a transaction of the application.

Rationale: developers adopt the library only if it fits what they already operate.

### IV. Workers use the API only

- A remote worker MUST NOT need database access or database credentials.
- The worker MUST open every connection. The server MUST NOT connect to a worker.
- Every worker request MUST be authenticated and limited to the queues and tasks of that worker.
- The API MUST be versioned, and the server MUST refuse an incompatible worker with a clear message.

Rationale: workers run in networks and clusters that the application does not control.

### V. Replaceable parts have small interfaces and shared tests

- Storage, delivery and worker authentication MUST each be a documented interface.
- Each interface MUST have a test suite that every implementation passes in full.
- A plugin MUST declare its capabilities, and the application MUST refuse to start when its
  configuration needs a capability that is missing.
- A new interface MUST NOT be added before a second implementation or a test double needs it.

Rationale: a second implementation shows whether an interface is correct. An unused one is only cost.

### VI. Failure behavior is tested first (NON-NEGOTIABLE)

- Each guarantee in Principle II MUST have a test that causes the failure: an expired lease, a late
  report, an interrupted parent, a rolled-back transaction.
- The tests of storage behavior MUST run on SQLite and on Postgres.
- A test MUST be written before or with the code that it covers, and MUST be seen to fail without it.
- Tests MUST control time through a clock, and MUST NOT depend on real delays longer than one second.

Rationale: errors in this kind of code appear only under load or after a failure.

### VII. Keep it simple

- A concept MUST be removed or postponed when an existing one can do the work. A workflow is a task
  that starts other tasks, not a separate type.
- A runtime dependency MUST have a written reason in the plan of the feature that adds it.
- Optional backends MUST be optional installations.

Rationale: OpsMill maintains this code for years.

## Security and Data Constraints

- Inputs, context, progress, logs and errors MUST NOT contain secrets. A task receives a reference and
  reads the secret while it executes.
- The library MUST store only a hash of a worker token.
- An error that the API returns to a user MUST NOT contain a stack trace. The stack trace goes to the
  logs of the server and the worker.
- Data that Stafett reads from the database or the API MUST be validated as data. It MUST NOT be
  executed or loaded as Python objects.

## Development Workflow

- Work on a feature follows Spec Kit: specify, plan, critique, tasks, implement.
- `uv run invoke check` MUST pass before each commit. Rules and tests MUST NOT be disabled to pass it.
- Public functions and classes MUST have type annotations and a docstring.
- A decision that affects the design MUST have a record in `dev/adr/`.
- A change that users notice MUST have a file in `changelog/`.

## Governance

This constitution takes precedence over the other guidelines of the repository.

- **Amendment**: a change is proposed in a pull request that explains the reason and the effect on
  existing code. A maintainer approves it.
- **Versioning**: MAJOR for a principle that is removed or redefined, MINOR for a new principle or
  section, PATCH for a clarification.
- **Compliance**: each plan MUST check its design against these principles, and MUST write the reason
  for each exception in its "Complexity Tracking" table. Reviewers check the same principles.

**Version**: 1.0.0 | **Ratified**: 2026-12-27 | **Last Amended**: 2026-12-27

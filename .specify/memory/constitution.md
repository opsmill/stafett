# Stafett Constitution

## Core Principles

### I. Stafett is a library inside the user's application

- Stafett MUST run inside the process of the application that installs it. It MUST NOT need a
  separate orchestration service.
- An optional backend, such as Redis, MUST remain optional. Removing it MUST NOT lose a run.
- Importing Stafett MUST NOT configure logging, install signal handlers or start an event loop.
- Stafett MUST use the users and the permissions of the application. It MUST NOT store user accounts.

Rationale: OpsMill teams want background tasks without operating another service.

### II. The SQL database holds the state

- The state of every run, event, trigger and schedule MUST be saved in the SQL database before
  Stafett reports it as accepted.
- A run that Stafett has accepted MUST NOT be lost when a process, a worker or a broker stops.
- A delivery plugin MUST carry run identifiers only, never inputs, results or credentials.
- A developer MUST be able to start a run or publish an event in the same database transaction as a
  change to the application's own data.

Rationale: one source for the state makes recovery possible and testable.

### III. Repeated execution is explicit

- Stafett MUST document that the code of a run can execute more than once.
- The default behavior after the loss of a worker MUST be to fail the run, not to repeat it.
- A worker MUST NOT change a run after its lease has expired.
- Each attempt MUST be recorded with its worker, its start, its end and its outcome.

Rationale: a repeated write to a network device can cause an outage. The developer of the task is the
only person who can state that a repetition is safe.

### IV. Workers are not trusted with the database

- A worker MUST communicate with the server only through the versioned HTTP API, also when it runs in
  the same process as the server.
- Every request MUST be authenticated. An access rule that is not configured MUST refuse access.
- A worker identity MUST be limited to named queues and tasks.
- Stafett MUST NOT store a worker token in a readable form.

Rationale: workers run in customer networks and clusters where database access is not acceptable.

### V. Failures are tested before features are complete

- Each requirement MUST have an automated test. Write the test for a bug before the fix.
- Each recovery rule MUST have a test that stops a worker or a server and checks the result.
- Database behavior MUST be tested on every supported database. A test for one database MUST NOT
  stand in for another.
- Each plugin interface MUST have a shared test suite. A plugin is supported only when it passes the
  whole suite.
- A test MUST NOT depend on real time passing. Use the injected clock.

Rationale: errors in this kind of code appear only under load or after a failure.

### VI. Small public API and few dependencies

- A public name MUST be exported from `src/stafett/__init__.py` or from a documented public module.
  Every other module and name MUST start with an underscore.
- Every public function MUST have type annotations and a docstring.
- A runtime dependency MUST be justified in a record in `dev/adr/`. The client library of an optional
  backend MUST be an optional dependency.
- Before adding a concept to the public API, the plan MUST show that existing concepts cannot express it.

Rationale: every application that installs Stafett inherits its dependencies and learns its concepts.

## Technical Constraints

- Stafett supports Python 3.11 and later.
- Stafett supports SQLite and PostgreSQL. SQLite supports one server process only.
- Library code MUST NOT block the event loop.
- Times are stored in UTC. A recurrence that depends on local time stores its time zone.
- Inputs, context and logs are stored in plain text, so the documentation MUST tell developers not to
  put secrets in them.

## Development Workflow

- A feature goes through specification, plan, critique, tasks and implementation with Spec Kit.
- `uv run invoke check` MUST pass before a change is reported as complete. A failing rule or test is
  fixed, not disabled.
- A design decision that outlives a specification is recorded in `dev/adr/`.
- A change that users notice has a file in `changelog/`.

## Governance

This constitution takes precedence over other practices in this repository. Each plan checks its design
against these principles and records every violation with its reason.

An amendment changes this file in a pull request that explains the reason and the effect on existing
specifications. The version follows semantic versioning: a major version removes or redefines a
principle, a minor version adds a principle or a rule, and a patch version clarifies the wording.

**Version**: 1.0.0 | **Ratified**: 2026-12-27 | **Last Amended**: 2026-12-27

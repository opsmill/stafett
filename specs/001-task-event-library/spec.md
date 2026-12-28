# Feature Specification: First version of the Stafett task and event library

**Feature Branch**: `claude/affectionate-edison-7gcgf8`

**Created**: 2026-12-27

**Status**: Ready for planning

**Input**: "Build a first version of Stafett based on the [initial design document](https://claude.ai/artifact/UFXx42Cwd9qiRaVEG938rp), from scratch, with a reference implementation that shows how it integrates into an existing application."

## Clarifications

### Session 2026-12-27

The requester delegated every decision of this session. The questions follow the lenses of the `opsmill-product-grilling-ideas` skill. Each answer was chosen by the agent and can be changed.

- Q: The design document asks whether to build this library or extend DBOS. Which one? → A: Build. The request says to build from scratch.
- Q: Which delivery phases of the design document does the first version contain? → A: Phase 1 (tasks) and phase 2 (events, schedules, live updates), because the first version must show an application that uses tasks, events and schedules together. From phase 3 it contains only a small Redis delivery plugin, because the design document asks for a second implementation to test the interface.
- Q: Which application is first? → A: Neither Styrmin nor Narnia. The reference implementation is a fictitious application that contains the four use cases of the design document.
- Q: What does a waiting parent do: stop and run again later, or stay in the memory of its worker? → A: It stays in memory and does not use an execution slot. Its code runs again only after a failure, so a developer does not have to write every parent as code that can run twice.
- Q: What happens when the server gives a run to a worker, but the answer never arrives? → A: The worker confirms each run before it executes any code. A run without a confirmation returns to the queue, whatever its recovery rule is, because no code was executed.
- Q: What happens to a failed child when its parent runs again? → A: It executes again if its own code raised an error. It does not if its worker was lost, if a user cancelled it or if an operator failed it. The design document covers only children that succeeded. A parent retry has no effect if it always receives the same recorded error.
- Q: May a worker that is limited to some tasks start any other task as a child? → A: No. By default it can start only the tasks that it may execute. An operator can allow more. Otherwise a stolen agent token could start every task.
- Q: What is the default for a scheduled time that was missed? → A: Skip it, record it and publish an event. A change window that starts eight hours late is more dangerous than one that does not start.
- Q: Does an interrupted run that waits for an operator keep its concurrency key? → A: Yes. The state of the device is unknown, so another run for the same device must not start.
- Q: Who can use the HTTP API for users when the application supplies no permission function? → A: Nobody. Every request is refused.
- Q: What stops a task that always kills its worker? → A: A run is executed again after the loss of a worker at most five times. Then it fails.
- Q: How are triggers stored when users create them at runtime? → A: As data: an event name, equality conditions, and a mapping from input names to event fields or constant values.
- Q: Does the library include a web UI? → A: No. The example application contains its own page.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Run a task that survives a failure (Priority: P1)

A developer declares a function as a task in an existing application. A user of that application starts a backup. The backup task starts one child task that creates the backup and another one that waits for it. If a worker stops, the task continues without creating a second backup.

**Why this priority**: every other story needs a run that is stored, executed and recovered.

**Independent Test**: start a backup in the example application, stop the worker during the second child, start a worker again, and count the backups.

**Acceptance Scenarios**:

1. **Given** a declared task, **When** application code starts it, **Then** the application receives a run identifier, and the run ends with its result.
2. **Given** a transaction that starts a run and changes application data, **When** the transaction is rolled back, **Then** neither the change nor the run exists.
3. **Given** a parent whose first child succeeded, **When** the worker of the parent stops, **Then** the parent runs again and the first child does not execute a second time.
4. **Given** a worker with one execution slot, **When** its parent waits for a child on the same worker, **Then** both finish.
5. **Given** a run whose worker disappeared, **When** 60 seconds have passed, **Then** the server has applied the recovery rule of the task: run again, fail, or wait for an operator.
6. **Given** a worker whose lease expired, **When** it reports a result, **Then** the server refuses the report.
7. **Given** a parent with children, **When** a user cancels it, **Then** the parent and its unfinished children are cancelled.

---

### User Story 2 - Run tasks on a remote worker without database access (Priority: P1)

An operator runs an agent in another network. The agent connects to the application with a token, receives runs from its queue and reports results. The operator can revoke the token.

**Why this priority**: OpsMill's agents run in customer clusters, where they cannot reach the database.

**Independent Test**: start the agent of the example application in its own process with only an address and a token, and run a backup.

**Acceptance Scenarios**:

1. **Given** a valid token for one queue, **When** the worker asks for work, **Then** it receives runs of that queue only.
2. **Given** no token, a revoked token, or a queue that the token does not allow, **When** a worker asks for work, **Then** the server refuses.
3. **Given** a worker with an incompatible API version, **When** it connects, **Then** the server refuses and states both versions.
4. **Given** a worker that is asked to stop, **When** its runs do not finish in the allowed time, **Then** it returns them before it exits.

---

### User Story 3 - Follow and control runs (Priority: P1)

A user follows a backup in the application's own page: its state, progress, current step, logs and children. The user can cancel it. The application decides who can do this.

**Why this priority**: an operator cannot trust a background task that they cannot view.

**Independent Test**: open the example page, start a backup, view the progress change without reloading, and cancel it.

**Acceptance Scenarios**:

1. **Given** a run that reports progress, **When** a user follows it, **Then** the user receives each new state, progress and log without asking repeatedly.
2. **Given** several runs, **When** a user filters by task, state, date, resource or context, **Then** only matching runs are returned.
3. **Given** a user without permission for a run, **When** they view or cancel it through the HTTP API, **Then** the server refuses.
4. **Given** waiting runs, **When** an operator views the queue, **Then** they view the number of waiting runs, the age of the oldest one and the connected workers.

---

### User Story 4 - Start tasks from events (Priority: P2)

Drift detection finds a device that has drifted and publishes an event. A trigger starts a remediation task for that device only. The remediation run shows which event started it.

**Why this priority**: this connects tasks without coupling their code, but needs runs first.

**Independent Test**: change one simulated device, run drift detection, and check that one remediation run exists for that device.

**Acceptance Scenarios**:

1. **Given** a trigger with conditions, **When** a matching event is published, **Then** one run starts with inputs taken from the event.
2. **Given** an event with context, **When** it starts a run, **Then** the run and its children can read the context.
3. **Given** an event that is processed twice, **When** both have finished, **Then** each matching trigger has started one run.
4. **Given** a trigger that starts a task that publishes the same event, **When** the chain exceeds the configured length, **Then** it stops and the event shows why.
5. **Given** a running application, **When** a developer creates, changes or disables a trigger, **Then** the change applies to the next event without a restart.

---

### User Story 5 - Schedule tasks (Priority: P2)

An operator schedules drift detection every hour, and a user schedules one deployment for Saturday at 02:00.

**Why this priority**: needs runs first, and is independent of events.

**Independent Test**: move the clock of the test tool forward and count the runs.

**Acceptance Scenarios**:

1. **Given** a one-time schedule, **When** its time arrives, **Then** one run starts and the schedule is finished.
2. **Given** a cron schedule with a time zone, **When** daylight saving time changes, **Then** runs keep the same local time.
3. **Given** an application that was stopped at a scheduled time, **When** it starts again, **Then** the rule of the schedule applies: skip the missed time, or run once.
4. **Given** several server processes, **When** a scheduled time arrives, **Then** one run starts.
5. **Given** a schedule, **When** a user pauses it, **Then** no run starts until it is resumed.

---

### User Story 6 - Test tasks without infrastructure (Priority: P3)

A developer tests a task and its children in memory, with substitute resources and a clock that the test controls.

**Why this priority**: it reduces the cost of adoption, and the library's own tests use it.

**Independent Test**: run the tests of the example application without a server, a worker process or a broker.

**Acceptance Scenarios**:

1. **Given** a task with children, **When** a test runs it with the test tool, **Then** the test receives the result and can read the runs, logs and events.
2. **Given** a schedule, **When** the test moves the clock forward, **Then** the scheduled run executes.

### Edge Cases

- Two server processes give out runs with the same concurrency key at the same moment: only one executes.
- A worker loses its connection during a run: it stops the task when its lease can no longer be valid.
- The network fails after the server saved a result but before the worker received the answer: the worker sends the result again and nothing changes.
- A parent uses the same key for two children in one attempt: the library raises an error.
- A run is cancelled before the worker confirms it: no task code executes.
- A trigger mapping produces invalid inputs: no run starts, the error is recorded on the event, and other triggers still work.
- A result is larger than the limit: the run fails with an explanation.
- Redis stops: runs still start, within the time of the database check.
- A task is no longer declared in the code: its waiting runs stay waiting and are visible in the queue statistics.

## Requirements *(mandatory)*

The identifiers in brackets are those of the design document.

### Functional Requirements

#### Tasks

- **FR-001** [TASK-1]: Developers MUST be able to declare an async function as a task. Stafett MUST validate its inputs and its result against the type annotations.
- **FR-002** [TASK-2]: Developers MUST be able to start a task from application code and receive a run identifier.
- **FR-003** [TASK-3, EVENT-5]: Developers MUST be able to start a task and publish an event in the application's own database transaction.
- **FR-004** [TASK-4]: Developers MUST be able to set a timeout, a number of retries and a retry delay for each task.
- **FR-005** [TASK-5]: Developers MUST be able to limit how many runs of a task execute at once, for the whole task or for each value of an input.
- **FR-006** [TASK-6]: Developers MUST be able to give a run a key, so that a repeated request for the same task returns the existing run.
- **FR-007** [TASK-7, TREE-4]: Users MUST be able to cancel a waiting or executing run. Its unfinished descendants MUST be cancelled too.

#### Child runs

- **FR-008** [TREE-1, TREE-2]: A task MUST be able to start child tasks one after another or at the same time, and to wait for them or continue.
- **FR-009** [TREE-3]: Users MUST be able to view the full tree of a run with the state of each child.
- **FR-010** [TREE-5]: A parent that waits for a child MUST NOT use an execution slot.
- **FR-011** [TREE-6]: When a parent runs again, a child that succeeded MUST return its recorded result without executing. Children MUST be matched by key.

#### Execution and recovery

- **FR-012**: The server MUST give each run to one worker at a time, with a lease and an attempt number that increases.
- **FR-013**: The server MUST detect a lost worker within 60 seconds by default and apply the recovery rule of the task: `fail` (the default), `retry` or `wait_for_operator`.
- **FR-014**: The server MUST refuse every report from an attempt whose lease has expired or was replaced.
- **FR-015**: Operators MUST be able to resolve a run that waits for them: execute it again, mark it as failed, or mark it as succeeded with a result.
- **FR-016**: A worker MUST confirm a run before it executes task code. A run without a confirmation MUST return to the queue.

#### Events and triggers

- **FR-017** [EVENT-1, EVENT-2]: Developers MUST be able to publish an event with a name, a resource, a payload and a context whose fields they define.
- **FR-018** [EVENT-3]: A run started by an event MUST be able to read the event. The run and its children MUST be able to read the context.
- **FR-019** [EVENT-4]: Stafett MUST publish its own events when a run starts, succeeds, fails, is cancelled or waits for an operator.
- **FR-020** [EVENT-6]: Users MUST be able to view which event started a run, and which runs an event started.
- **FR-021** [TRIGGER-1, TRIGGER-2]: A trigger MUST start a task when an event matches a name and conditions, with inputs taken from the event.
- **FR-022** [TRIGGER-3]: Developers MUST be able to declare triggers in code, and to create, change and disable triggers at runtime.
- **FR-023** [TRIGGER-4]: One event MUST start each matching trigger at most once.
- **FR-024** [TRIGGER-5]: Stafett MUST stop a chain of events and tasks that exceeds a configured length, and record it.

#### Schedules

- **FR-025** [SCHEDULE-1, SCHEDULE-2]: Users MUST be able to schedule a task once, at an interval, or with a cron expression and a time zone.
- **FR-026** [SCHEDULE-3]: Users MUST be able to view, change, pause and delete schedules at runtime.
- **FR-027** [SCHEDULE-4]: Each schedule MUST state what happens to a missed time: skip it or run once.
- **FR-044**: Users MUST be able to limit how late a scheduled run may start. A run that no worker starts in this time MUST fail.
- **FR-028** [SCHEDULE-5]: Each scheduled time MUST start at most one run.

#### Workers

- **FR-029** [WORKER-1, WORKER-2]: A worker MUST use only the documented HTTP API, and MUST open every connection.
- **FR-030** [WORKER-3, WORKER-4, WORKER-5]: The server MUST authenticate every request, limit each identity to queues, tasks and events that it may publish, and allow one identity to be revoked.
- **FR-031** [WORKER-6]: The worker API MUST have a version. The server MUST refuse an incompatible worker with an explanation.
- **FR-032** [WORKER-7]: A worker that is asked to stop MUST finish its runs or return them.

#### Monitoring

- **FR-033** [MONITOR-1, MONITOR-2, MONITOR-3]: A task MUST be able to report a percentage, a message, a step, structured data and logs. The application MUST receive them as live updates.
- **FR-034** [MONITOR-4]: Users MUST be able to filter runs by task, state, date, resource and context.
- **FR-035** [MONITOR-5]: Operators MUST be able to view workers, waiting runs and the age of the oldest waiting run.
- **FR-036** [MONITOR-7]: Operators MUST be able to set how long finished runs, with their logs, and events are kept. A default MUST apply.

#### Integration

- **FR-037** [APP-1, APP-2]: Developers MUST be able to mount Stafett in an existing ASGI application, with the application's own function deciding who can view, start, cancel, resolve and manage.
- **FR-038** [APP-3, APP-4]: Stafett MUST be able to use the application's SQLAlchemy async engine with its own table prefix or schema, on SQLite and PostgreSQL.
- **FR-039** [APP-5]: Stafett MUST supply database migrations that the application can apply from its own migration process.
- **FR-040** [APP-6]: Tasks MUST receive application resources without global variables.
- **FR-041** [APP-7]: Developers MUST be able to test tasks in memory, with a controlled clock.
- **FR-042**: Delivery, storage and worker authentication MUST be replaceable through documented interfaces with shared test suites. Stafett MUST refuse to start with a configuration that a plugin does not support.
- **FR-043**: The repository MUST contain an example application with its own users, permissions and database, which integrates Stafett and covers the use cases of the design document.

### Key Entities

- **Task**: a function that Stafett can run, with its options.
- **Run**: one request to execute a task. It has inputs, a state, progress, a result or error, and can have a parent.
- **Attempt**: one execution of a run by one worker.
- **Lease**: the right of one attempt to execute a run for a limited time.
- **Event**: a record that something happened, with a resource, a payload and a context.
- **Trigger**: a rule that starts a task when an event matches. **Trigger match**: the record of one event that matched one trigger.
- **Schedule**: a rule that starts a task once or repeatedly.
- **Worker**: a process that executes runs. **Worker token**: a credential with allowed queues and tasks.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: All eleven acceptance tests of the design document pass, except those that need NATS, Styrmin or Narnia. The example application replaces Styrmin and Narnia.
- **SC-002**: The server applies the recovery rule within 60 seconds after a worker disappears, with the default settings.
- **SC-003**: A cancelled task stops within 10 seconds, with the default settings, when it uses cancellable async code.
- **SC-004**: The same tests pass on both supported databases and with both delivery methods.
- **SC-005**: An application adds background tasks without a change to its user, permission or data models.
- **SC-006**: A remote worker runs a complete backup with only a server address and a token.
- **SC-007**: Of 200 runs executed by several workers on two server processes, each one executes exactly once when no failure occurs.

## Assumptions

- Performance targets are not known. The first version is measured, but has no target.
- The clocks of the server processes are synchronized to within a few seconds.
- Application code that calls the Python API is trusted. The permission function applies to the HTTP API.
- The license is not decided, so the first version is not published to a package index.

## Out of Scope

- NATS delivery, OpenTelemetry traces and Prometheus metrics (phase 3 of the design document).
- Triggers that wait for several events, or for an event that does not arrive (TRIGGER-6).
- Execution in a separate process or a Kubernetes Job.
- Plugin interfaces for live updates, execution, serialization, large results and telemetry. Phase 1 of the design document asks only for storage, delivery and worker authentication.
- Storage of large results outside the database.
- A web UI in the library, workers in other languages, and running untrusted code safely.
- A change to Styrmin or Narnia.

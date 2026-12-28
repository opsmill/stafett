# Architecture

Stafett has two parts. The server part runs inside the application and changes the state in the database. The worker part asks the server for runs and executes them. Both parts are in the same package.

```mermaid
flowchart LR
  user([User]) -->|page and API| app
  subgraph process [Application process]
    app[Application code] -->|start, publish, schedule| server[Stafett server part]
    inner[Worker in the process] -->|same HTTP API, in memory| server
  end
  agent[Remote worker] -->|HTTPS and token| server
  server -->|transactions| db[(SQL database of the application)]
  server <-.->|run identifiers| redis[(Redis, optional)]
```

## Modules

| Module | Responsibility |
| --- | --- |
| `_app.py` | `TaskApp`, the public class for declarations, configuration, starts and queries |
| `_tasks.py` | One task: its options, and the conversion of inputs and results to JSON |
| `_rules.py` | Conditions of triggers, mapping of inputs, and times of schedules |
| `_engine.py` | Every change of state, each one in a database transaction |
| `_server.py` | The loops for recovery, events, schedules and retention, and the waiting requests |
| `_http.py`, `_protocol.py` | The HTTP API for workers (`/worker/v1`) and users (`/api/v1`) |
| `_worker.py`, `_context.py` | The worker, and the `RunContext` that a task receives |
| `storage.py`, `delivery.py`, `redis.py`, `auth.py` | The supplied plugins |
| `plugins.py` | The interfaces of storage, delivery and worker authentication |
| `testing.py` | Tests in memory with a controlled clock, and the test suites that plugins must pass |

The worker modules must not import `_engine.py`, `_server.py` or `storage.py`. A worker knows only the messages in `_protocol.py`.

## Life of a run

```mermaid
stateDiagram-v2
  [*] --> pending: start, trigger, schedule or parent
  pending --> running: a worker claims the run
  running --> pending: not confirmed, retry, or returned
  running --> succeeded
  running --> failed: error without a retry left, or worker lost
  running --> cancelled
  running --> blocked: worker lost, wait_for_operator
  blocked --> pending: operator chooses retry
  blocked --> succeeded: operator
  blocked --> failed: operator
  pending --> cancelled
  pending --> failed: not started in time
```

1. `start` inserts the run. With `session=`, the run is part of the transaction of the application.
2. A worker waits in a request for up to 20 seconds. The delivery plugin wakes up this request, and the server claims a run in the database.
3. The worker sends a first report, which confirms that the code is about to execute. After that it executes the function.
4. The worker sends a report every 5 seconds, or sooner when progress or logs change. Each report renews the lease of 45 seconds. `ctx.save_checkpoint` sends a report at once and waits for the answer, so the next attempt receives the data. The answer tells the worker if a user cancelled the run.
5. The worker sends the result. The state, the attempt and the event `stafett.run.succeeded` are saved in one transaction.

When the lease ends, the recovery loop applies the rule of the task. See [record 0004](../adr/0004-confirm-a-run-before-its-code-executes.md).

## Calls from a task to the application

A task on a remote worker can call the API of the application, for example to read a secret. The application checks the call with `TaskApp.check_lease`. It accepts only the current attempt, from the worker that executes it, during its lease. With `session=`, it locks the run until the transaction of the application ends, so the recovery loop cannot give the run to another worker in between. See [record 0008](../adr/0008-let-the-application-check-the-lease-of-a-run.md).

## Queues and priorities

Each task has one queue, and each worker names the queues that it serves. A worker receives no run of another queue. When several runs can start, the server compares them in this order:

1. The priority of the queue, from `TaskApp.queue`. A queue that is not declared has the priority 0.
2. The priority of the run, from `start` or from the task.
3. Child runs before other runs.
4. The age of the run.

The server reads the priority of a queue from its own declarations, not from those of a remote worker. See [record 0007](../adr/0007-compare-the-priority-of-queues-first.md).

## Events and schedules

An event is saved first and processed afterwards. The processing inserts at most one row for each event and trigger, and inserts the run in the same transaction. Repeated processing therefore starts no second run. The runs that an event starts receive its context.

A schedule has a next time. In one transaction, the server locks the schedule, inserts the run and saves the following time. Two servers cannot start the same time twice.

## Rules that every change must keep

- Lock a parent row before its children.
- Try the lock of a concurrency key, and do not wait for it.
- Use the clock of the engine, not the system clock.
- Check the lease and the attempt number before a worker changes a run.
- A loop continues with the next record when one record causes an error.
- Give a request of a worker the same effect when it is repeated.

## Known limits

- Several processes: when some server processes have new code and others have old code, an old process can record a new trigger or schedule as `invalid`. Stop all server processes before you start the new version.
- SQLite: an open write transaction of the application makes Stafett wait. Keep these transactions short.
- Cancellation: a task that blocks the event loop or ignores its cancellation continues to execute.
- Interruptions: when the application is not reachable for longer than the lease, its workers stop their runs and the rule of each task applies.
- Children: when a parent fails, its other children continue. Cancelling the parent also cancels them.
- Concurrency keys: two parents that each hold a key which a child of the other one needs wait for each other. Set a `timeout` on such tasks.
- Queues: runs in a queue with a low priority wait while queues with a higher priority always have waiting runs. A priority does not interrupt runs that execute. Use a separate worker for a queue that must always make progress.
- Logs: a line can appear twice after a network failure.
- Shutdown: a web server waits for open requests of remote workers and pages. Set a limit, for example `--timeout-graceful-shutdown 3` for uvicorn.
- Number of waiting runs: the claim reads the waiting runs of its queues. In a test with 40,000 waiting runs on PostgreSQL, a claim took about 0.2 seconds.

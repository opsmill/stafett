# Data model: First version of the Stafett task and event library

All tables have the prefix `stafett_` by default. Identifiers are text and increase with time (UUID version 7). Times are in UTC.

## Tables

| Table | Main columns | Uniqueness |
| --- | --- | --- |
| `runs` | task, queue, state, inputs, result, error, failure_reason, context, resource, priority, available_at, start_before, parent_id, root_id, child_key, parent_attempt, key, concurrency_key, concurrency_limit, attempt, confirmed, failures, losses, retries, retry_delay, timeout, on_worker_lost, worker_id, lease_expires_at, cancel_requested, event_id, schedule_id, chain_length, progress columns, version, created_at, started_at, finished_at | (task, key), (parent_id, child_key) |
| `attempts` | run_id, number, worker_id, claimed_at, started_at, ended_at, outcome, error | (run_id, number) |
| `logs` | run_id, attempt, time, level, message | |
| `events` | name, resource, payload, context, run_id, key, chain_length, created_at, processed_at | (run_id, key) |
| `triggers` | name, source (`code` or `runtime`), event, conditions, task, inputs, enabled | name |
| `trigger_matches` | event_id, trigger_name, run_id, outcome, error | (event_id, trigger_name) |
| `schedules` | key, task, inputs, context, at, every, cron, timezone, on_missed, start_within_seconds, enabled, next_at, last_at, last_outcome | key |
| `workers` | name, identity, queues, tasks, version, slots, last_seen_at, stopped_at | |
| `worker_tokens` | name, token_hash, queues, tasks, start_tasks, events, created_at, revoked_at | name, token_hash |
| `meta` | key, value: the schema version | key |

## States of a run

```text
             start                claim and confirm            success
          ┌─────────► pending ───────────────────► running ───────────► succeeded
          │             ▲  │                        │ │ │
          │             │  │ cancel                 │ │ └── error, no retry left ──► failed
          │             │  ▼                        │ │
          │             │ cancelled ◄── cancel ─────┘ │
          │             │                             │
          │             ├── error, retry left ────────┤
          │             ├── worker lost: retry ───────┤
          │             │                             └── worker lost: wait_for_operator ──► blocked
          │             └── operator: execute again ──────────────────────────────────────────┤
          │                                  failed / succeeded ◄── operator: other choice ────┘
```

- `pending` includes runs with a start time in the future.
- The final states are `succeeded`, `failed` and `cancelled`.
- One exception: a new attempt of a parent sets a failed child back to `pending`, when the reason of the failure is `error`. A child that failed after the loss of a worker, that an operator failed or that a user cancelled stays as it is, and the parent receives the error.
- `failure_reason` is `error`, `worker_lost`, `operator` or `not_started`.

## Rules

- `attempt` increases at each claim. It is the number that a worker must send with each request about the run.
- A worker request is accepted only when the run is `running`, the attempt is the current one, the identity is the one that claimed the run, and `lease_expires_at` is in the future.
- An attempt that is not confirmed within 10 seconds returns to `pending`, whatever its recovery rule is.
- The execution options of the task are copied into the run when it is created, so a run can be recovered after its task was removed from the code.
- Saving a schedule again with the same key and the same times keeps its next time and whether it is enabled. Saving the triggers of the code again keeps whether each one is enabled.
- `blocked` runs count in the concurrency limit. `pending` runs do not.
- A finished tree of runs is deleted when its top-level run finished before the retention time and no run of the tree is unfinished. An event is kept as long as a run that it started is unfinished.

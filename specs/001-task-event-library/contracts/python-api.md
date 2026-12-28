# Contract: Python API

## Declare

```python
from stafett import TaskApp, RunContext, on_event, from_event

tasks = TaskApp(lifespan=resources)  # resources: an async context manager that yields one object


@tasks.task(
    name=None,  # default: the function name
    queue="default",
    timeout=None,  # seconds for one attempt
    retries=0,  # attempts after an error raised by the task
    retry_delay=0,  # seconds
    on_worker_lost="fail",  # "fail", "retry" or "wait_for_operator"
    concurrency=None,  # runs of this task at once; default 1 when concurrency_key is set
    concurrency_key=None,  # name of an input; the limit applies to each value
    priority=0,
)
async def backup(ctx: RunContext[Resources], deployment_id: str) -> str: ...


tasks.include(agent_tasks)  # adds the tasks and triggers of another TaskApp

tasks.trigger(
    on_event("device.drift_detected", where={"payload.severity": "high"}),
    start=remediate,
    inputs=lambda event: {"device": event.resource},  # or {"device": from_event("resource")}
    name=None,  # default: "<event>:<task>"
)
```

Conditions compare for equality. A list matches when the value is one of its elements. An event name can end with `*`.

## Configure and run

```python
tasks.configure(
    storage=SQLStorage(engine, table_prefix="stafett_", schema=None),
    delivery=DatabaseDelivery(),
    worker_auth=WorkerTokens(),
    authorize=can_access,  # async or sync function: AccessRequest -> bool
    settings=Settings(...),  # lease, intervals, retention, limits
    context_model=None,  # Pydantic model that validates every context
)
app.mount("/tasks", tasks.asgi())
async with tasks.running(worker=True, queues=["default"], slots=10):  # inside the application's lifespan
    ...
```

## Use

| Method | Effect |
| --- | --- |
| `start(task, *args, key, session, context, resource, priority, at, start_within, **kwargs) -> Run` | Starts a run |
| `publish(name, resource, payload, context, session) -> Event` | Publishes an event |
| `schedule(task, *args, at / every / cron, timezone, key, on_missed, start_within, context, **kwargs) -> Schedule` | Creates a schedule, or updates the one with the same key |
| `get_run`, `list_runs`, `get_tree`, `get_logs`, `get_attempts` | Read runs |
| `wait(run_id, seconds) -> Run`, `follow(run_id) -> AsyncIterator[RunUpdate]` | Wait for and follow a run |
| `cancel(run_id)`, `resolve(run_id, "retry" / "failed" / "succeeded", result)` | Control runs |
| `get_event`, `list_events` | Read events with their trigger matches |
| `list_triggers`, `create_trigger`, `update_trigger`, `delete_trigger` | Manage triggers |
| `list_schedules`, `update_schedule`, `delete_schedule` | Manage schedules |
| `list_workers`, `queue_statistics` | Operate |
| `create_worker_token(name, queues, tasks, start_tasks, events) -> str`, `revoke_worker_token(name)` | Manage tokens |

## Inside a task: `RunContext`

`run_id`, `attempt`, `context`, `event`, `resources`, and:

| Method | Effect |
| --- | --- |
| `await ctx.run(task, *args, key=None, **kwargs)` | Starts a child, waits, returns its result. Raises `ChildRunError` when it does not succeed |
| `await ctx.start(task, *args, key=None, **kwargs) -> ChildRun` | Starts a child without waiting. `await child.result()` waits later |
| `await ctx.publish(name, resource, payload, context, key=None)` | Publishes an event once, even when the task runs again |
| `ctx.progress(percent, message, step, data)`, `ctx.log(message, level)` | Report progress and logs |

`key` is the task name by default. For an event it is the name and the resource. Using the same key twice in one attempt raises `DuplicateKeyError`.

A task input cannot have the name of an option of `start`, `schedule` or `ctx.run`. The declaration then raises an error.

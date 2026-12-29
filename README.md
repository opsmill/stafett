# Stafett

Stafett is a Python library that adds async tasks, events and schedules to any application, without a separate orchestration service.

Stafett is a prototype, and its public API can still change.

*Stafett* is the Swedish word for a relay race: work passes from one worker to the next.

A team adds Stafett to its application to do work outside of web requests:

- Execute tasks in the application process or on a remote machine that has no database access.
- Continue after a process stops. The state is in the SQL database of the application.
- Start tasks when an event happens, at a time, or on a schedule.
- Show progress, logs and results to users, with the permissions of the application.

## Requirements

- Python 3.11 or later
- SQLite, or PostgreSQL for several server processes
- Redis is optional

## Add a task to a FastAPI application

Install Stafett from PyPI with the driver of your database, `sqlite` or `postgres`:

```bash
uv add "stafett[sqlite]"
```

```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import create_async_engine

from stafett import RunContext, TaskApp, from_event, on_event
from stafett.storage import SQLStorage

tasks = TaskApp()


@tasks.task(retries=2, retry_delay=10, on_worker_lost="retry")
async def check_device(ctx: RunContext, device: str) -> bool:
    ctx.progress(50, "Comparing the configuration")
    await ctx.publish("device.drift_detected", resource=device)
    return True


@tasks.task(on_worker_lost="wait_for_operator", concurrency_key="device")
async def repair_device(ctx: RunContext, device: str) -> None:
    ctx.log(f"Repairing {device}")


tasks.trigger(on_event("device.drift_detected"), start=repair_device, inputs={"device": from_event("resource")})


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    engine = create_async_engine("sqlite+aiosqlite:///app.db")
    storage = SQLStorage(engine)
    await storage.migrate()
    tasks.configure(storage=storage)
    async with tasks.running():
        await tasks.schedule(check_device, "leaf1", cron="0 * * * *", key="hourly-check")
        yield
    await engine.dispose()


app = FastAPI(lifespan=lifespan)
app.mount("/tasks", tasks.asgi())


@app.post("/devices/{device}/check")
async def check(device: str) -> str:
    run = await tasks.start(check_device, device)
    return run.id
```

Without an `authorize` function, the mounted API refuses every user. The [example application](https://github.com/opsmill/stafett/blob/main/examples/fleet/README.md) shows permissions, a page with live progress, a remote worker and tests.

## Separate and prioritize work with queues

Declare each queue with a priority, and give each task a queue. A task without one uses the queue `default`, which has the priority 0.

```python
urgent = tasks.queue("urgent", priority=10)
reports = tasks.queue("reports", priority=-10)


@tasks.task(queue=urgent)
async def restore_device(ctx: RunContext, device: str) -> None: ...


@tasks.task(queue=reports)
async def create_report(ctx: RunContext) -> None: ...
```

Each worker names the queues from which it receives runs. The worker in the application process serves only `default` unless you name others:

```python
async with tasks.running(queues=[urgent, "default"]):
    yield
```

A remote worker names them on the command line:

```bash
uv run stafett worker myapp.tasks:tasks --server https://myapp.example.com/tasks --queue urgent --queue reports
```

A program that also does other work can run the worker itself:

```python
await tasks.work("https://myapp.example.com/tasks", token=read_token, queues=["urgent"], stop=stop)
```

A worker of several queues receives the runs of the queue with the highest priority first. The `priority` of a task or of `start` decides the order inside one queue. While `urgent` always has waiting runs, the same worker starts no run of `reports`. Start a separate worker for a queue that must always make progress.

`tasks.queue_statistics()` returns the priority and the waiting runs of each queue, and `tasks.list_workers()` returns the queues of each worker.

## Decide what happens after an interruption

The code of a run can execute more than once, so each task states what Stafett does when its worker stops:

- `on_worker_lost="fail"` is the default. The run fails.
- `on_worker_lost="retry"` executes the run again. Use it when a repetition is safe.
- `on_worker_lost="wait_for_operator"` keeps the run until a person decides.

A task with the rule `retry` can save what it has started, so that the next attempt continues instead of starting it twice:

```python
@tasks.task(on_worker_lost="retry")
async def back_up(ctx: RunContext, device: str) -> None:
    if ctx.checkpoint is None:
        await ctx.save_checkpoint({"job": f"{device}-{ctx.run_id}"})
    await start_or_find_job(ctx.checkpoint["job"])
```

When a task writes to the database of your application and then starts a child, use one transaction for both: `child = await ctx.start(task, session=session)`, commit, then `await child.result()`. This needs a worker inside the application process.

Do not put secrets in inputs, results, context, checkpoints, events or logs. Stafett saves them as plain text. A task can read a secret from the API of your application, which checks the request with `tasks.check_lease(run_id, attempt, worker=...)`.

[Architecture](https://github.com/opsmill/stafett/blob/main/dev/knowledge/architecture.md) explains the design and the known limits.

## Development

Install [uv](https://docs.astral.sh/uv/), then install the package and the development tools:

```bash
uv sync
```

Run the linters and the tests:

```bash
uv run invoke check
```

[Getting started](https://github.com/opsmill/stafett/blob/main/dev/guides/getting-started.md) explains how to submit a change. AI coding agents read their instructions from [AGENTS.md](https://github.com/opsmill/stafett/blob/main/AGENTS.md).

## License

Stafett is available under the [Apache License 2.0](https://github.com/opsmill/stafett/blob/main/LICENSE).

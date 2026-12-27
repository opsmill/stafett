# Stafett

Stafett is a Python library that adds async tasks, events and schedules to any application, without a separate orchestration service.

Stafett is a prototype, and its public API can still change.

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

Stafett is not published on PyPI yet. Install it from the repository, with the driver of your database:

```bash
uv add "stafett[sqlite] @ git+https://github.com/opsmill/stafett"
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

Without an `authorize` function, the mounted API refuses every user. The [example application](examples/fleet/README.md) shows permissions, a page with live progress, a remote worker and tests.

## Decide what happens after an interruption

The code of a run can execute more than once, so each task states what Stafett does when its worker stops:

- `on_worker_lost="fail"` is the default. The run fails.
- `on_worker_lost="retry"` executes the run again. Use it when a repetition is safe.
- `on_worker_lost="wait_for_operator"` keeps the run until a person decides.

Do not put secrets in inputs, results, context, events or logs. Stafett saves them as plain text.

[Architecture](dev/knowledge/architecture.md) explains the design and the known limits.

## Development

Install [uv](https://docs.astral.sh/uv/), then install the package and the development tools:

```bash
uv sync
```

Run the linters and the tests:

```bash
uv run invoke check
```

[Getting started](dev/guides/getting-started.md) explains how to submit a change. AI coding agents read their instructions from [AGENTS.md](AGENTS.md).

"""Tasks for a worker in a separate process. `test_remote_worker.py` starts it."""

import asyncio
from pathlib import Path
from typing import Any

from stafett import RunContext, TaskApp

tasks: TaskApp[Any] = TaskApp()


@tasks.task(queue="agent")
async def echo(ctx: RunContext, text: str) -> str:
    ctx.progress(50, "half")
    return text


@tasks.task(queue="agent", on_worker_lost="retry")
async def wait_for_file(ctx: RunContext, path: str) -> int:
    file = await asyncio.to_thread(Path, path)
    while not await asyncio.to_thread(file.exists):  # noqa: ASYNC110 - another process creates the file
        await asyncio.sleep(0.02)
    return ctx.attempt


@tasks.task(queue="agent", on_worker_lost="wait_for_operator")
async def change_device(ctx: RunContext, path: str) -> int:
    return await wait_for_file.function(ctx, path)

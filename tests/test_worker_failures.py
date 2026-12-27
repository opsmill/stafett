"""What the worker does when the database, a value or the code of a task causes an error."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from stafett import InvalidInputError, RunContext, RunState, TaskApp
from stafett._json import clean_text, encode_json
from stafett._worker import Worker
from stafett.plugins import Storage
from stafett.testing import Clock

from .helpers import running


@pytest.fixture
def tasks() -> TaskApp[Any]:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def quick(ctx: RunContext) -> str:
        return "done"

    @app.task(on_worker_lost="retry")
    async def endless(ctx: RunContext) -> None:
        await asyncio.Event().wait()

    @app.task()
    async def broken(ctx: RunContext) -> None:
        raise ValueError("broken")

    return app


async def test_in_process_worker_continues_after_a_database_interruption(
    tasks: TaskApp[Any], storage: Storage, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("stafett._worker._RETRY_SECONDS", 0.02)
    refused = asyncio.Event()

    def refuse() -> Any:  # noqa: ANN401
        refused.set()
        raise ConnectionRefusedError

    async with running(tasks, storage, clock), tasks.in_process_worker():
        with monkeypatch.context() as interruption:
            interruption.setattr(storage, "begin", refuse)
            interruption.setattr(storage, "read", refuse)
            await asyncio.wait_for(refused.wait(), 5)
            await asyncio.sleep(0.1)

        run = await tasks.start(tasks.tasks["quick"])

        assert (await tasks.wait(run.id, 10)).result == "done"


async def test_error_in_the_lifespan_stops_the_start_of_the_application(storage: Storage, clock: Clock) -> None:
    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        raise RuntimeError("no password")
        yield

    app: TaskApp[None] = TaskApp(lifespan)

    @app.task()
    async def work(ctx: RunContext[None]) -> None: ...

    async with running(app, storage, clock):
        with pytest.raises(RuntimeError, match="no password"):
            async with app.in_process_worker():
                pass


@pytest.mark.parametrize(
    "progress",
    [{"percent": float("nan")}, {"data": {"file": "\udcff"}}, {"data": {"file": "a\0"}}, {"data": {"x": "a" * 1001}}],
)
async def test_incorrect_progress_raises_an_error_in_the_task(
    storage: Storage, clock: Clock, progress: dict[str, Any]
) -> None:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def work(ctx: RunContext) -> str:
        ctx.progress(1, "before")
        with pytest.raises(InvalidInputError):
            ctx.progress(**progress)
        ctx.progress(message="after \udcff\0")
        return "done"

    async with running(app, storage, clock, max_payload_bytes=1000), app.in_process_worker():
        run = await app.wait((await app.start(work)).id, 10)

    assert (run.result, run.progress.percent, run.progress.message) == ("done", 1, "after ?")


async def test_text_that_is_not_unicode_does_not_lose_the_outcome(storage: Storage, clock: Clock) -> None:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def result(ctx: RunContext) -> str:
        return "\udcff"

    @app.task()
    async def error(ctx: RunContext) -> None:
        ctx.log("\udcff\0")
        raise ValueError("file \udcff\0")

    async with running(app, storage, clock), app.in_process_worker():
        first = await app.wait((await app.start(result)).id, 10)
        second = await app.wait((await app.start(error)).id, 10)

    assert (first.state, first.failure_reason, second.failure_reason) == (RunState.FAILED, "error", "error")
    assert second.error is not None
    assert second.error.message == "file ?"


async def test_many_large_log_lines_arrive(storage: Storage, clock: Clock) -> None:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def work(ctx: RunContext) -> str:
        for _ in range(700):
            ctx.log("漢" * 10_000)
        return "done"

    async with running(app, storage, clock), app.in_process_worker():
        run = await app.wait((await app.start(work)).id, 20)
        logs = await app.get_logs(run.id)

    assert run.result == "done"
    assert len(logs) == 700


async def test_unexpected_error_of_the_reports_stops_the_task(
    tasks: TaskApp[Any], storage: Storage, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail(_: object) -> None:
        raise RuntimeError

    monkeypatch.setattr("stafett._worker.Execution._report_regularly", fail)
    async with running(tasks, storage, clock), tasks.in_process_worker() as worker:
        await tasks.start(tasks.tasks["endless"])
        async with asyncio.timeout(5):
            while not worker._executions:  # noqa: ASYNC110
                await asyncio.sleep(0.01)
            while worker._executions:  # noqa: ASYNC110
                await asyncio.sleep(0.01)


async def test_child_in_finally_does_not_block_the_cancellation(storage: Storage, clock: Clock) -> None:
    app: TaskApp[Any] = TaskApp()
    started = asyncio.Event()

    @app.task()
    async def cleanup(ctx: RunContext) -> None: ...

    @app.task()
    async def work(ctx: RunContext) -> None:
        try:
            started.set()
            await asyncio.Event().wait()
        finally:
            await ctx.run(cleanup)

    async with running(app, storage, clock), app.in_process_worker():
        run = await app.start(work)
        await asyncio.wait_for(started.wait(), 5)
        await asyncio.sleep(0.1)
        await app.cancel(run.id)

        assert (await app.wait(run.id, 5)).state is RunState.CANCELLED


async def _is_free(worker: Worker, slots: int) -> None:
    async with asyncio.timeout(5):
        while worker._free != slots:  # noqa: ASYNC110
            await asyncio.sleep(0.01)


async def test_failed_gather_returns_its_slot(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    broken, endless = tasks.tasks["broken"], tasks.tasks["endless"]

    @tasks.task()
    async def parent(ctx: RunContext) -> None:
        await asyncio.gather(ctx.run(endless), ctx.run(broken))

    async with running(tasks, storage, clock), tasks.in_process_worker(slots=2) as worker:
        for _ in range(3):
            run = await tasks.wait((await tasks.start(parent)).id, 10)
            assert run.state is RunState.FAILED
            await tasks.cancel(run.id)
            await _is_free(worker, 2)
        await asyncio.sleep(0.05)
        assert worker._free == 2


async def test_request_that_always_fails_is_not_repeated_forever(
    tasks: TaskApp[Any], storage: Storage, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("stafett._worker._RETRY_SECONDS", 0.02)

    @tasks.task()
    async def publish(ctx: RunContext) -> None:
        await ctx.publish("thing")

    async def fail(*_: object, **__: object) -> None:
        raise OSError

    async with running(tasks, storage, clock, lease_seconds=0.5) as harness, tasks.in_process_worker():
        monkeypatch.setattr(harness.engine, "publish_from_run", fail)
        run = await tasks.wait((await tasks.start(publish)).id, 10)

    assert (run.state, run.failure_reason) == (RunState.FAILED, "error")


async def test_nul_in_a_name_is_refused(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    @tasks.task()
    async def publish(ctx: RunContext) -> None:
        await ctx.publish("thing", "a\0b")

    async with running(tasks, storage, clock), tasks.in_process_worker():
        run = await tasks.wait((await tasks.start(publish)).id, 10)

    assert run.error is not None
    assert run.error.type == "InvalidInputError"


def test_nul_check_ignores_text_that_looks_like_an_escape() -> None:
    assert encode_json("x", r"\u0000") == rb'"\\u0000"'
    for value in ("\0", "\\\0"):
        with pytest.raises(InvalidInputError, match="NUL"):
            encode_json("x", value)
    assert clean_text("a\0\udcffb", 3) == "a?b"

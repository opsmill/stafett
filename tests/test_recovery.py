import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import httpx
import pytest

from stafett import LeaseLostError, RunContext, RunState, Settings, TaskApp
from stafett._worker import InProcessTransport, Worker, headers
from stafett.plugins import Storage
from stafett.testing import Clock

from .helpers import OTHER_WORKER, WORKER, running


@pytest.fixture
def tasks() -> TaskApp[Any]:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def unsafe(ctx: RunContext) -> None: ...

    @app.task(on_worker_lost="retry")
    async def safe(ctx: RunContext) -> None: ...

    @app.task(on_worker_lost="wait_for_operator")
    async def device(ctx: RunContext) -> None: ...

    return app


@pytest.mark.parametrize(
    ("task", "state"), [("unsafe", RunState.FAILED), ("safe", RunState.PENDING), ("device", RunState.BLOCKED)]
)
async def test_rule_of_the_task_applies_when_the_worker_is_lost(
    tasks: TaskApp[Any], storage: Storage, clock: Clock, task: str, state: RunState
) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks[task])
        await harness.claimed()

        clock.advance(timedelta(seconds=44))
        await harness.engine.recover_lost_runs()
        assert (await tasks.get_run(run.id)).state is RunState.RUNNING

        clock.advance(timedelta(seconds=1))
        await harness.engine.recover_lost_runs()

        found = await tasks.get_run(run.id)
        assert found.state is state
        assert found.error is not None
        assert found.error.type == "WorkerLost"
        assert [attempt.outcome for attempt in await tasks.get_attempts(run.id)] == ["lost"]


def test_server_detects_a_lost_worker_with_the_default_settings_within_60_seconds() -> None:
    settings = Settings()

    assert settings.lease_seconds + settings.maintenance_interval_seconds + settings.report_interval_seconds < 60


async def test_reports_keep_the_lease(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["unsafe"])
        await harness.claimed()
        for _ in range(5):
            clock.advance(timedelta(seconds=30))
            await harness.engine.report(WORKER, run.id, 1)
            await harness.engine.recover_lost_runs()

        assert (await tasks.get_run(run.id)).state is RunState.RUNNING


async def test_unconfirmed_run_returns_to_the_queue(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["unsafe"])
        await harness.claimed(confirm=False)
        clock.advance(timedelta(seconds=11))
        await harness.engine.recover_lost_runs()

        assert (await tasks.get_run(run.id)).state is RunState.PENDING
        assert (await harness.claimed(OTHER_WORKER)).attempt == 2
        assert [attempt.outcome for attempt in await tasks.get_attempts(run.id)] == ["unconfirmed", None]


async def test_late_reports_are_refused(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        engine = harness.engine
        run = await tasks.start(tasks.tasks["safe"])
        await harness.claimed()
        clock.advance(timedelta(seconds=46))

        # The lease has expired, but the maintenance loop has not found it yet.
        with pytest.raises(LeaseLostError):
            await engine.complete(WORKER, run.id, 1, "succeeded")

        await engine.recover_lost_runs()
        await harness.claimed(OTHER_WORKER)
        for attempt in (1, 2):
            with pytest.raises(LeaseLostError):
                await engine.report(WORKER, run.id, attempt)
            with pytest.raises(LeaseLostError):
                await engine.complete(WORKER, run.id, attempt, "succeeded")

        await engine.complete(OTHER_WORKER, run.id, 2, "succeeded")
        assert (await tasks.get_run(run.id)).state is RunState.SUCCEEDED


async def test_repeated_completion_changes_nothing(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["safe"])
        await harness.claimed()

        await harness.engine.complete(WORKER, run.id, 1, "succeeded")
        await harness.engine.complete(WORKER, run.id, 1, "succeeded")

        with pytest.raises(LeaseLostError):
            await harness.engine.complete(WORKER, run.id, 1, "failed")
        assert len(await tasks.list_events(name="stafett.run.succeeded")) == 1


async def test_run_that_always_loses_its_worker_fails(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock, max_worker_losses=2) as harness:
        run = await tasks.start(tasks.tasks["safe"])
        for _ in range(3):
            await harness.claimed()
            await harness.lose_worker()

        found = await tasks.get_run(run.id)
        assert found.state is RunState.FAILED
        assert found.error is not None
        assert "3 times" in found.error.message


async def test_cancelled_run_never_returns_to_the_queue(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        lost, returned, failed, blocked = [
            (await tasks.start(tasks.tasks[name])).id for name in ("safe", "safe", "safe", "device")
        ]
        for _ in range(4):
            await harness.claimed()
        for run_id in (lost, returned, failed):
            assert (await tasks.cancel(run_id)).state is RunState.RUNNING
        await harness.engine.complete(WORKER, returned, 1, "returned")
        await harness.engine.complete(WORKER, failed, 1, "failed", error={"type": "E", "message": "m"})
        await harness.lose_worker()
        await tasks.cancel(blocked)

        for run_id in (lost, returned, failed, blocked):
            assert (await tasks.get_run(run_id)).state is RunState.CANCELLED


async def test_run_cancelled_before_its_confirmation_does_not_execute(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["safe"])
        await harness.claimed(confirm=False)

        assert (await tasks.cancel(run.id)).state is RunState.CANCELLED
        with pytest.raises(LeaseLostError):
            await harness.engine.report(WORKER, run.id, 1)


async def test_run_can_be_recovered_after_its_task_was_removed(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["device"])
        await harness.claimed()
        del tasks.tasks["device"]
        await harness.lose_worker()

        assert (await tasks.get_run(run.id)).state is RunState.BLOCKED


async def test_error_in_one_run_does_not_stop_the_recovery_of_others(
    tasks: TaskApp[Any], storage: Storage, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with running(tasks, storage, clock) as harness:
        runs = [await tasks.start(tasks.tasks["unsafe"]) for _ in range(3)]
        for _ in runs:
            await harness.claimed()
        apply = harness.engine._apply_worker_lost_rule

        async def fail_for_the_first(tx: Any, row: Any, outcome: str) -> None:  # noqa: ANN401
            if row["id"] == runs[0].id:
                raise RuntimeError
            await apply(tx, row, outcome)

        monkeypatch.setattr(harness.engine, "_apply_worker_lost_rule", fail_for_the_first)
        await harness.lose_worker()

        states = [(await tasks.get_run(run.id)).state for run in runs]
        assert states == [RunState.RUNNING, RunState.FAILED, RunState.FAILED]


class UnreliableTransport(httpx.AsyncBaseTransport):
    """Fails after the server processed the request, or before it receives one."""

    def __init__(self, transport: httpx.AsyncBaseTransport) -> None:
        self.transport = transport
        self.count = 0
        self.disconnected = False

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if self.disconnected:
            raise httpx.ConnectError("disconnected")
        response = await self.transport.handle_async_request(request)
        self.count += 1
        if self.count % 2 == 0 and not request.url.path.endswith("/claim"):
            raise httpx.ReadError("the answer was lost")
        return response

    async def aclose(self) -> None:
        await self.transport.aclose()


@asynccontextmanager
async def _worker(tasks: TaskApp[Any], transport: httpx.AsyncBaseTransport) -> AsyncGenerator[None]:
    authorization = headers(f"Internal {tasks._configured().internal_token}")
    async with httpx.AsyncClient(transport=transport, base_url="http://test/", headers=authorization) as http:
        worker = Worker(tasks, http, queues=["default"])
        execution = asyncio.create_task(worker.run(0))
        yield
        worker.stop()
        await execution


async def test_worker_repeats_requests_whose_answer_was_lost(
    storage: Storage, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("stafett._worker._RETRY_SECONDS", 0.02)
    app: TaskApp[Any] = TaskApp()
    calls: list[str] = []

    @app.task()
    async def child(ctx: RunContext, number: int) -> int:
        calls.append("child")
        return number

    @app.task()
    async def parent(ctx: RunContext) -> int:
        calls.append("parent")
        await ctx.publish("half.done")
        return await ctx.run(child, 1, key="a") + await ctx.run(child, 2, key="b")

    transport = UnreliableTransport(InProcessTransport(app.asgi()))
    async with running(app, storage, clock), _worker(app, transport):
        run = await app.wait((await app.start(parent)).id, 20)

        assert run.result == 3
        assert sorted(calls) == ["child", "child", "parent"]
        assert len(await app.list_events(name="half.done")) == 1


async def test_disconnected_worker_stops_the_task_before_its_lease_ends(storage: Storage, clock: Clock) -> None:
    app: TaskApp[Any] = TaskApp()
    started, cancelled = asyncio.Event(), asyncio.Event()

    @app.task()
    async def endless(ctx: RunContext) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    transport = UnreliableTransport(InProcessTransport(app.asgi()))
    async with running(app, storage, clock, lease_seconds=1), _worker(app, transport):
        await app.start(endless)
        await asyncio.wait_for(started.wait(), 10)

        transport.disconnected = True

        await asyncio.wait_for(cancelled.wait(), 5)
        transport.disconnected = False  # The server learns that the worker stops, so the test ends at once.

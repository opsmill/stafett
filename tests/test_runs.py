import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from functools import partial
from typing import Any

import pytest
from sqlalchemy import Column, Integer, MetaData, Table, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from stafett import (
    ConfigurationError,
    InvalidInputError,
    InvalidStateError,
    NotFoundError,
    Run,
    RunContext,
    RunState,
    TaskApp,
    TaskDefinitionError,
)
from stafett.plugins import Storage
from stafett.storage import PostgreSQLStorage, SQLiteStorage
from stafett.testing import Clock

from .helpers import OTHER_WORKER, WORKER, running


@pytest.fixture
def tasks() -> TaskApp[Any]:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def double(ctx: RunContext, number: int) -> int:
        return number * 2

    @app.task(retries=2, retry_delay=60)
    async def unstable(ctx: RunContext, succeed_at: int) -> int:
        if ctx.attempt < succeed_at:
            raise ValueError(f"attempt {ctx.attempt}")
        return ctx.attempt

    @app.task(timeout=0.05)
    async def slow(ctx: RunContext) -> None:
        await asyncio.Event().wait()

    @app.task(concurrency_key="device")
    async def write(ctx: RunContext, device: str) -> None: ...

    @app.task(concurrency=2)
    async def limited(ctx: RunContext) -> None: ...

    @app.task(on_worker_lost="wait_for_operator", concurrency_key="device")
    async def careful(ctx: RunContext, device: str) -> int:
        return 1

    return app


async def test_run_ends_with_its_result(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness, tasks.in_process_worker():
        run = await tasks.start(tasks.tasks["double"], 21, context={"user": "ann"}, resource="r1")
        assert run.state is RunState.PENDING

        finished = await tasks.wait(run.id, 10)

        assert (finished.state, finished.result, finished.context) == (RunState.SUCCEEDED, 42, {"user": "ann"})
        assert [attempt.outcome for attempt in await tasks.get_attempts(run.id)] == ["succeeded"]
        assert await harness.claim() is None


async def test_error_is_recorded_and_retried_after_the_delay(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    async with running(tasks, storage, clock) as harness, tasks.in_process_worker():
        run = await tasks.start(tasks.tasks["unstable"], succeed_at=3)

        def waits_after(attempt: int, run: Run) -> bool:
            return run.state is RunState.PENDING and run.attempt == attempt

        for number in (1, 2):
            waiting = await harness.until(run.id, partial(waits_after, number))
            assert waiting.error is not None
            assert waiting.error.message == f"attempt {number}"
            clock.advance(timedelta(seconds=61))
        await harness.settle()

        finished = await tasks.get_run(run.id)
        assert (finished.state, finished.result, finished.error) == (RunState.SUCCEEDED, 3, None)


async def test_run_fails_when_no_retry_is_left(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["unstable"], succeed_at=9)
        for attempt in (1, 2, 3):
            await harness.claimed()
            await harness.engine.complete(WORKER, run.id, attempt, "failed", error={"type": "E", "message": "m"})
            assert await harness.claim() is None
            clock.advance(timedelta(seconds=60))

        assert (await tasks.get_run(run.id)).state is RunState.FAILED
        assert await harness.claim() is None


async def test_timeout_stops_the_task(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock), tasks.in_process_worker():
        run = await tasks.wait((await tasks.start(tasks.tasks["slow"])).id, 10)

        assert run.state is RunState.FAILED
        assert run.error is not None
        assert run.error.type == "TimeoutError"
        assert "0.05 seconds" in run.error.message


async def test_same_key_returns_the_existing_run(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock):
        runs = await asyncio.gather(*(tasks.start(tasks.tasks["double"], n, key="request-1") for n in range(5)))
        other = await tasks.start(tasks.tasks["write"], "a", key="request-1")

        assert len({run.id for run in runs}) == 1
        assert other.id != runs[0].id


async def test_run_belongs_to_the_transaction_of_the_application(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    metadata = MetaData(schema=storage.tables.metadata.schema)
    orders = Table("orders", metadata, Column("id", Integer, primary_key=True))
    assert isinstance(storage, SQLiteStorage | PostgreSQLStorage)
    async with storage.engine.begin() as connection:
        await connection.run_sync(metadata.create_all)

    async with running(tasks, storage, clock) as harness:

        async def fail_after_start() -> None:
            async with AsyncSession(storage.engine) as session, session.begin():
                await session.execute(orders.insert().values(id=1))
                await tasks.start(tasks.tasks["double"], 1, session=session)
                await tasks.publish("order.created", session=session)
                raise RuntimeError

        with pytest.raises(RuntimeError):
            await fail_after_start()
        assert await tasks.list_runs() == []
        assert await tasks.list_events() == []

        waiting = asyncio.create_task(harness.server.delivery.wait(["default"], 10))
        async with AsyncSession(storage.engine) as session, session.begin():
            await session.execute(orders.insert().values(id=2))
            run = await tasks.start(tasks.tasks["double"], 1, session=session)
            await tasks.publish("order.created", session=session)
        await asyncio.wait_for(waiting, 5)  # The commit wakes up a waiting worker.

        assert [found.id for found in await tasks.list_runs()] == [run.id]
        assert [event.name for event in await tasks.list_events()] == ["order.created"]
        async with storage.read() as connection:
            assert (await connection.execute(select(func.count()).select_from(orders))).scalar() == 1


async def test_concurrency_key_allows_one_run_for_each_value(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    write = tasks.tasks["write"]
    async with running(tasks, storage, clock) as harness:
        first = await tasks.start(write, "a")
        second = await tasks.start(write, "a")
        third = await tasks.start(write, "b")

        assert (await harness.claimed()).id == first.id
        assert (await harness.claimed()).id == third.id
        assert await harness.claim() is None

        await harness.engine.complete(WORKER, first.id, 1, "succeeded")
        assert (await harness.claimed()).id == second.id


async def test_concurrency_limit_holds_for_parallel_claims(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        for _ in range(6):
            await tasks.start(tasks.tasks["limited"])

        for _ in range(5):
            await asyncio.gather(*(harness.claim() for _ in range(6)))

        assert len(await tasks.list_runs(state=RunState.RUNNING)) == 2


async def test_parallel_claims_give_each_run_to_one_worker(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        for number in range(10):
            await tasks.start(tasks.tasks["double"], number)

        claimed = await asyncio.gather(*(harness.claim(who) for _ in range(8) for who in (WORKER, OTHER_WORKER)))

        identifiers = [assignment.run.id for assignment in claimed if assignment]
        assert len(identifiers) == len(set(identifiers)) == 10


async def test_priority_then_age_decide_the_order(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    double = tasks.tasks["double"]
    async with running(tasks, storage, clock) as harness:
        old = await tasks.start(double, 1)
        new = await tasks.start(double, 2)
        urgent = await tasks.start(double, 3, priority=5)
        later = await tasks.start(double, 4, priority=9, at=clock() + timedelta(hours=1))

        assert [(await harness.claimed()).id for _ in range(3)] == [urgent.id, old.id, new.id]
        assert await harness.claim() is None
        clock.advance(timedelta(hours=1))
        assert (await harness.claimed()).id == later.id


async def test_operator_decides_about_a_blocked_run(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    careful = tasks.tasks["careful"]
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(careful, "a")
        following = await tasks.start(careful, "a")
        await harness.claimed()
        with pytest.raises(InvalidStateError):
            await tasks.resolve(run.id, "retry")
        await harness.lose_worker()

        assert (await tasks.get_run(run.id)).state is RunState.BLOCKED
        assert await harness.claim() is None  # The state of the device is unknown, so its key stays in use.

        assert (await tasks.resolve(run.id, "retry")).state is RunState.PENDING
        assert (await harness.claimed()).attempt == 2
        await harness.lose_worker()
        with pytest.raises(InvalidInputError):
            await tasks.resolve(run.id, "succeeded", "not a number")
        resolved = await tasks.resolve(run.id, "succeeded", 7)
        assert (resolved.state, resolved.result) == (RunState.SUCCEEDED, 7)

        assert (await harness.claimed()).id == following.id
        await harness.lose_worker()
        assert (await tasks.resolve(following.id, "failed")).state is RunState.FAILED


async def test_run_that_starts_too_late_fails(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["double"], 1, start_within=timedelta(minutes=5))
        clock.advance(timedelta(minutes=6))

        assert await harness.claim() is None
        await harness.server.maintain()

        failed = await tasks.get_run(run.id)
        assert (failed.state, failed.failure_reason) == (RunState.FAILED, "not_started")


async def test_payload_limits(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock, max_payload_bytes=1000):
        with pytest.raises(InvalidInputError, match="larger"):
            await tasks.start(tasks.tasks["write"], "a" * 1001)
        with pytest.raises(InvalidInputError, match="NUL"):
            await tasks.start(tasks.tasks["write"], "a\0b")
        with pytest.raises(InvalidInputError, match="longer"):
            await tasks.start(tasks.tasks["double"], 1, key="k" * 501)
        with pytest.raises(NotFoundError):
            await tasks.get_run("unknown")


async def test_large_result_fails_the_run_with_an_explanation(storage: Storage, clock: Clock) -> None:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def large(ctx: RunContext) -> str:
        return "x" * 2000

    async with running(app, storage, clock, max_payload_bytes=1000), app.in_process_worker():
        run = await app.wait((await app.start(large)).id, 10)

        assert run.state is RunState.FAILED
        assert run.error is not None
        assert "larger than 1000 bytes" in run.error.message


async def test_task_of_another_app_must_be_included(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    other: TaskApp[Any] = TaskApp()

    @other.task()
    async def separate(ctx: RunContext) -> None: ...

    async with running(tasks, storage, clock):
        with pytest.raises(TaskDefinitionError):
            await tasks.start(separate)


async def test_each_task_app_supplies_its_own_resources(storage: Storage, clock: Clock) -> None:
    events: list[str] = []

    def lifespan(name: str) -> Any:  # noqa: ANN401
        @asynccontextmanager
        async def resources() -> Any:  # noqa: ANN401
            events.append(f"open {name}")
            yield name
            events.append(f"close {name}")

        return resources

    first: TaskApp[str] = TaskApp(lifespan("first"))
    second: TaskApp[str] = TaskApp(lifespan("second"))

    @first.task()
    async def one(ctx: RunContext[str]) -> str:
        return ctx.resources

    @second.task()
    async def two(ctx: RunContext[str]) -> str:
        return ctx.resources

    first.include(second)
    async with running(first, storage, clock), first.in_process_worker():
        assert (await first.wait((await first.start(one)).id, 10)).result == "first"
        assert (await first.wait((await first.start(two)).id, 10)).result == "second"

    assert events == ["open first", "open second", "close second", "close first"]


async def test_start_without_configuration() -> None:
    tasks: TaskApp[Any] = TaskApp()

    @tasks.task()
    async def nothing(ctx: RunContext) -> None: ...

    with pytest.raises(ConfigurationError):
        await tasks.start(nothing)


async def test_savepoint_does_not_announce_a_run(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    assert isinstance(storage, SQLiteStorage | PostgreSQLStorage)
    async with running(tasks, storage, clock) as harness:
        announced: list[str] = []

        async def ready(queue: str, run_id: str) -> None:
            announced.append(run_id)

        harness.server.delivery.ready = ready
        async with AsyncSession(storage.engine) as session, session.begin():
            async with session.begin_nested():
                run = await tasks.start(tasks.tasks["double"], 1, session=session)
            await asyncio.sleep(0.05)
            assert announced == []
        await asyncio.sleep(0.05)

    assert announced == [run.id]

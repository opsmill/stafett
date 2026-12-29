import asyncio
import contextlib
from collections import Counter
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from stafett import (
    ChildRunError,
    ConfigurationError,
    DuplicateKeyError,
    InvalidInputError,
    RunCancelledError,
    RunContext,
    RunState,
    RunTree,
    TaskApp,
)
from stafett.plugins import Storage
from stafett.storage import PostgreSQLStorage, SQLiteStorage
from stafett.testing import Clock

from .helpers import WORKER, running


class Example:
    """Tasks that count how often they execute."""

    def __init__(self) -> None:
        self.calls: Counter[str] = Counter()
        self.release = asyncio.Event()
        self.started = asyncio.Event()
        self.tasks: TaskApp[Any] = TaskApp()
        app, calls = self.tasks, self.calls

        @app.task()
        async def create(ctx: RunContext, name: str) -> str:
            calls[f"create {name}"] += 1
            return f"backup-{name}"

        @app.task()
        async def wait(ctx: RunContext) -> None:
            calls["wait"] += 1
            self.started.set()
            await self.release.wait()

        @app.task(on_worker_lost="retry")
        async def backup(ctx: RunContext, name: str) -> str:
            identifier = await ctx.run(create, name, key="create")
            await ctx.run(wait, key="wait")
            return identifier

        @app.task()
        async def fan_out(ctx: RunContext, count: int, depth: int) -> int:
            if depth == 0:
                return 1
            results = await asyncio.gather(
                *(ctx.run(fan_out, count, depth - 1, key=f"part-{number}") for number in range(count))
            )
            return sum(results)

        @app.task()
        async def broken(ctx: RunContext) -> None:
            calls["broken"] += 1
            raise ValueError("broken")

        @app.task(retries=1)
        async def careless(ctx: RunContext) -> str:
            try:
                await ctx.run(broken)
            except ChildRunError as exc:
                calls[f"received {exc.error and exc.error['message']}"] += 1
                raise
            return "unreachable"

        @app.task()
        async def same_key(ctx: RunContext) -> str:
            await ctx.start(create, "a")
            with pytest.raises(DuplicateKeyError):
                await ctx.start(create, "b")
            return "refused"

        @app.task(concurrency_key="name", concurrency=3)
        async def recursive(ctx: RunContext, name: str) -> None:
            await ctx.run(recursive, name)

        @app.task()
        async def forget(ctx: RunContext) -> str:
            return (await ctx.start(create, "later")).id


@pytest.fixture
def example() -> Example:
    return Example()


async def test_parents_on_a_full_worker_finish(example: Example, storage: Storage, clock: Clock) -> None:
    fan_out = example.tasks.tasks["fan_out"]
    async with running(example.tasks, storage, clock), example.tasks.in_process_worker(slots=1):
        parents = [await example.tasks.start(fan_out, 2, 2) for _ in range(3)]

        for parent in parents:
            assert (await example.tasks.wait(parent.id, 20)).result == 4


async def test_tree_contains_every_child(example: Example, storage: Storage, clock: Clock) -> None:
    async with running(example.tasks, storage, clock), example.tasks.in_process_worker():
        run = await example.tasks.start(example.tasks.tasks["fan_out"], 2, 2, context={"tenant": "x"}, resource="r")
        await example.tasks.wait(run.id, 10)

        tree = await example.tasks.get_tree(run.id)

        def flatten(node: RunTree) -> list[RunTree]:
            return [node, *(found for child in node.children for found in flatten(child))]

        nodes = flatten(tree)
        assert len(nodes) == 7
        assert {node.run.child_key for node in tree.children} == {"part-0", "part-1"}
        assert all((node.run.context, node.run.resource) == ({"tenant": "x"}, "r") for node in nodes)


async def test_parent_that_runs_again_does_not_repeat_a_successful_child(
    example: Example, storage: Storage, clock: Clock
) -> None:
    async with running(example.tasks, storage, clock) as harness:
        async with example.tasks.in_process_worker(grace_seconds=0):
            run = await example.tasks.start(example.tasks.tasks["backup"], "db")
            await asyncio.wait_for(example.started.wait(), 10)
        # The worker stopped. It returned the parent, which runs again, and the child, which fails.
        assert (await example.tasks.get_run(run.id)).state is RunState.PENDING
        child = (await example.tasks.get_tree(run.id)).children[1].run
        assert (child.state, child.failure_reason) == (RunState.FAILED, "worker_lost")

        async with example.tasks.in_process_worker():
            finished = await example.tasks.wait(run.id, 10)

        assert finished.state is RunState.FAILED  # Its second child must not be repeated without a rule.
        assert finished.attempt == 2
        assert example.calls == {"create db": 1, "wait": 1}
        assert harness.server.is_running


async def test_retry_of_a_parent_repeats_a_child_whose_code_failed(
    example: Example, storage: Storage, clock: Clock
) -> None:
    async with running(example.tasks, storage, clock), example.tasks.in_process_worker():
        run = await example.tasks.wait((await example.tasks.start(example.tasks.tasks["careless"])).id, 10)

        assert run.state is RunState.FAILED
        assert run.error is not None
        assert run.error.type == "ChildRunError"
        # The child executes once for each of the two attempts, and each attempt receives its error.
        assert example.calls == {"broken": 2, "received broken": 2}
        child = (await example.tasks.get_tree(run.id)).children[0].run
        assert child.attempt == 2


async def test_child_of_a_lost_worker_is_not_repeated_by_its_parent(
    example: Example, storage: Storage, clock: Clock
) -> None:
    async with running(example.tasks, storage, clock) as harness:
        parent = await example.tasks.start(example.tasks.tasks["backup"], "db")
        await harness.claimed()
        child = await harness.engine.start_child(WORKER, parent.id, 1, "create", "create", {"name": "db"})
        await harness.claimed()
        await harness.lose_worker()
        assert (await harness.claimed()).id == parent.id

        again = await harness.engine.start_child(WORKER, parent.id, 2, "create", "create", {"name": "db"})

        assert (again.id, again.state, again.failure_reason) == (child.id, RunState.FAILED, "worker_lost")


async def test_changed_code_can_reorder_children(example: Example, storage: Storage, clock: Clock) -> None:
    async with running(example.tasks, storage, clock) as harness:
        parent = await example.tasks.start(example.tasks.tasks["backup"], "db")
        await harness.claimed()
        start = harness.engine.start_child
        first = await start(WORKER, parent.id, 1, "create", "create", {"name": "db"})
        await harness.claimed()
        await harness.engine.complete(WORKER, first.id, 1, "succeeded", result="backup-db")
        await harness.lose_worker()
        await harness.claimed()

        await start(WORKER, parent.id, 2, "new", "create", {"name": "other"})
        found = await start(WORKER, parent.id, 2, "create", "create", {"name": "changed"})

        assert (found.id, found.result) == (first.id, "backup-db")
        with pytest.raises(InvalidInputError, match="already identifies"):
            await start(WORKER, parent.id, 2, "create", "wait", {})


async def test_same_key_twice_in_one_attempt_is_an_error(example: Example, storage: Storage, clock: Clock) -> None:
    async with running(example.tasks, storage, clock), example.tasks.in_process_worker():
        run = await example.tasks.start(example.tasks.tasks["same_key"])

        assert (await example.tasks.wait(run.id, 10)).result == "refused"


async def test_child_cannot_wait_for_the_concurrency_key_of_its_ancestor(
    example: Example, storage: Storage, clock: Clock
) -> None:
    async with running(example.tasks, storage, clock), example.tasks.in_process_worker():
        run = await example.tasks.wait((await example.tasks.start(example.tasks.tasks["recursive"], "a")).id, 10)

        assert run.state is RunState.FAILED
        assert run.error is not None
        assert "concurrency limit" in run.error.message


async def test_child_without_waiting_outlives_its_parent(example: Example, storage: Storage, clock: Clock) -> None:
    async with running(example.tasks, storage, clock) as harness, example.tasks.in_process_worker():
        run = await example.tasks.wait((await example.tasks.start(example.tasks.tasks["forget"])).id, 10)
        await harness.settle()

        assert (await example.tasks.get_run(run.result)).state is RunState.SUCCEEDED


async def test_cancelling_a_parent_cancels_its_children(example: Example, storage: Storage, clock: Clock) -> None:
    async with running(example.tasks, storage, clock) as harness, example.tasks.in_process_worker():
        run = await example.tasks.start(example.tasks.tasks["backup"], "db")
        await asyncio.wait_for(example.started.wait(), 10)

        assert (await example.tasks.cancel(run.id)).cancel_requested
        await harness.settle()

        tree = await example.tasks.get_tree(run.id)
        assert tree.run.state is RunState.CANCELLED
        assert [node.run.state for node in tree.children] == [RunState.SUCCEEDED, RunState.CANCELLED]


async def test_cancelled_parent_cannot_start_a_child(example: Example, storage: Storage, clock: Clock) -> None:
    async with running(example.tasks, storage, clock) as harness:
        parent = await example.tasks.start(example.tasks.tasks["backup"], "db")
        await harness.claimed()

        async def start(number: int) -> None:
            with contextlib.suppress(RunCancelledError):
                await harness.engine.start_child(WORKER, parent.id, 1, f"c{number}", "create", {"name": "x"})

        await asyncio.gather(*(start(number) for number in range(5)), example.tasks.cancel(parent.id))
        await harness.engine.complete(WORKER, parent.id, 1, "cancelled")

        tree = await example.tasks.get_tree(parent.id)
        assert {node.run.state for node in [tree, *tree.children]} == {RunState.CANCELLED}
        assert await harness.claim() is None


async def test_cancelling_a_finished_parent_reaches_its_children(
    example: Example, storage: Storage, clock: Clock
) -> None:
    async with running(example.tasks, storage, clock) as harness:
        parent = await example.tasks.start(example.tasks.tasks["backup"], "db")
        await harness.claimed()
        child = await harness.engine.start_child(WORKER, parent.id, 1, "create", "create", {"name": "db"})
        await harness.engine.complete(WORKER, parent.id, 1, "failed", error={"type": "E", "message": "m"})
        assert (await example.tasks.get_run(child.id)).state is RunState.PENDING

        await example.tasks.cancel(parent.id)

        assert (await example.tasks.get_run(parent.id)).state is RunState.FAILED
        assert (await example.tasks.get_run(child.id)).state is RunState.CANCELLED


async def test_children_start_before_new_work(example: Example, storage: Storage, clock: Clock) -> None:
    async with running(example.tasks, storage, clock) as harness:
        parent = await example.tasks.start(example.tasks.tasks["backup"], "a")
        await example.tasks.start(example.tasks.tasks["backup"], "b")
        await harness.claimed()
        child = await harness.engine.start_child(WORKER, parent.id, 1, "create", "create", {"name": "a"})

        assert (await harness.claimed()).id == child.id


async def test_child_fails_when_no_worker_starts_it_in_time(storage: Storage, clock: Clock) -> None:
    app: TaskApp[Any] = TaskApp()

    @app.task(queue="agent")
    async def on_agent(ctx: RunContext) -> None: ...

    @app.task()
    async def parent(ctx: RunContext) -> str:
        with pytest.raises(ChildRunError) as caught:
            await ctx.run(on_agent, start_within=timedelta(seconds=30))
        return caught.value.error["type"] if caught.value.error else ""

    async with running(app, storage, clock, maintenance=True) as harness, app.in_process_worker():
        run = await app.start(parent)
        async with asyncio.timeout(10):
            while not await app.list_runs(task=on_agent):  # noqa: ASYNC110 - the parent creates the child
                await asyncio.sleep(0.02)
        harness.clock.advance(timedelta(seconds=31))

        assert (await app.wait(run.id, 10)).result == "NotStarted"


@pytest.mark.parametrize("commit", [True, False])
async def test_child_in_a_session_exists_only_after_the_commit(
    commit: bool, storage: SQLiteStorage | PostgreSQLStorage, clock: Clock
) -> None:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def child(ctx: RunContext) -> str:
        return "done"

    @app.task()
    async def parent(ctx: RunContext) -> str:
        async with AsyncSession(storage.engine) as session:
            started = await ctx.start(child, session=session)
            if not commit:
                await session.rollback()
                return "nothing"
            await session.commit()
        return await started.result()

    async with running(app, storage, clock), app.in_process_worker():
        run = await app.start(parent, context={"tenant": "x"})
        assert (await app.wait(run.id, 10)).result == ("done" if commit else "nothing")
        children = await app.list_runs(task=child)
        assert [(row.parent_id, row.context) for row in children] == ([(run.id, {"tenant": "x"})] if commit else [])


async def test_only_the_worker_in_the_application_process_starts_a_child_in_a_session(
    storage: SQLiteStorage | PostgreSQLStorage, clock: Clock
) -> None:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def parent(ctx: RunContext) -> None:
        async with AsyncSession(storage.engine) as session:
            await ctx.start(parent, session=session)

    async with running(app, storage, clock), app.in_process_worker() as worker:
        worker.start_child_in_session = None  # As in a remote worker.
        run = await app.wait((await app.start(parent)).id, 10)

    assert run.error is not None
    assert run.error.type == ConfigurationError.__name__
